"""PySpark lineage tracer - monkey-patches PySpark to capture DataFrame operations."""

from __future__ import annotations

import inspect
import threading
import time
import uuid
from contextvars import ContextVar
from functools import wraps
from pathlib import Path
from typing import Any, Callable, Dict, List, Optional, Tuple

from pyspark.sql import DataFrame, GroupedData, SparkSession
from pyspark.sql.readwriter import DataFrameReader, DataFrameWriter

from traceloom.db import feed_lineage_duckdb
from traceloom.tracers._base import (
    DFEvent,
    auto_project_root,
    build_record,
    extract_dfs,
    io_fingerprint,
)


def _spark_shape(df: DataFrame) -> Tuple[int, int] | None:
    """Return (rows, cols) for a Spark DataFrame.

    Row count is expensive (triggers computation), so we only return column count.
    """
    try:
        return (None, len(df.columns))
    except Exception:
        return None


def _extract_uri_spark(label: str, args: tuple, kwargs: dict) -> str | None:
    path_keywords = ("path", "paths", "tableName", "table", "url")
    for kw in path_keywords:
        if kw in kwargs and isinstance(kwargs[kw], (str, Path)):
            return str(kwargs[kw])
    if args and isinstance(args[0], (str, Path)):
        return str(args[0])
    return None


def _safe_args(args):
    out = []
    for a in args:
        if isinstance(a, DataFrame):
            out.append({"DataFrame": {"id": id(a), "shape": _spark_shape(a)}})
        else:
            out.append(repr(a)[:300])
    return out


def _safe_kwargs(kwargs):
    out = {}
    for k, v in kwargs.items():
        if isinstance(v, DataFrame):
            out[k] = {"DataFrame": {"id": id(v), "shape": _spark_shape(v)}}
        else:
            out[k] = repr(v)[:300]
    return out


class PySparkLineageTracer:
    def __init__(self, project_root: str | Path, sample_rows: int = 0):
        self.project_root = Path(project_root).resolve()
        self._events_var: ContextVar[Optional[List[DFEvent]]] = ContextVar(
            "spark_df_events", default=None
        )
        self._seq_var: ContextVar[int] = ContextVar("spark_df_events_seq", default=0)
        self._sample_rows = sample_rows

        self._suppress_internal_var: ContextVar[bool] = ContextVar(
            "spark_df_suppress_internal", default=False
        )

        self._orig: Dict[str, Any] = {}
        self._origin_map: Dict[int, Dict[str, Any]] = {}

    # --------- scope / stack ---------

    def _events(self) -> Optional[List[DFEvent]]:
        return self._events_var.get()

    def _active(self) -> bool:
        return self._events() is not None

    def _is_user_file(self, filename: str) -> bool:
        if not filename:
            return False
        try:
            p = Path(filename).resolve()
        except Exception:
            return False

        this_file = Path(__file__).resolve()
        if p == this_file:
            return False

        if not str(p).startswith(str(self.project_root)):
            return False

        if "site-packages" in p.parts or ".venv" in p.parts or "venv" in p.parts:
            return False

        return True

    def _find_user_caller(self) -> Tuple[Optional[str], Optional[int], Optional[str]]:
        """Walk the stack and return the outermost user-code frame.

        Collects all consecutive user-code frames (skipping tracer frames)
        and returns the last one — the frame closest to the decorated
        function, not a helper module.
        """
        stack = inspect.stack()
        this_file = str(Path(__file__).resolve())

        user_frames: list = []
        found_user = False

        for fi in stack:
            if not fi.filename:
                continue
            try:
                frame_file = str(Path(fi.filename).resolve())
            except Exception:
                continue

            if frame_file == this_file:
                if found_user:
                    break
                continue

            if self._is_user_file(fi.filename):
                found_user = True
                user_frames.append(fi)
            elif found_user:
                break

        if user_frames:
            fi = user_frames[-1]
            return fi.filename, fi.lineno, fi.function

        return None, None, None

    def _next_seq(self) -> int:
        s = self._seq_var.get() + 1
        self._seq_var.set(s)
        return s

    def _emit(
        self,
        kind: str,
        df: DataFrame,
        label: str,
        details: Dict[str, Any] | None = None,
        caller_info: Tuple[Optional[str], Optional[int], Optional[str]] | None = None,
    ):
        evs = self._events()
        if evs is None or self._suppress_internal_var.get():
            return

        token = self._events_var.set(None)
        try:
            if caller_info:
                file, line, func = caller_info
            else:
                file, line, func = self._find_user_caller()

            if file is None:
                return

            sample = None
            if self._sample_rows > 0 and isinstance(df, DataFrame):
                try:
                    rows = df.limit(self._sample_rows).collect()
                    sample = [row.asDict() for row in rows]
                except Exception:
                    sample = None

            evs.append(
                DFEvent(
                    seq=self._next_seq(),
                    ts=time.time(),
                    kind=kind,
                    df_id=id(df),
                    df_shape=_spark_shape(df),
                    label=label,
                    details=details or {},
                    caller_file=file,
                    caller_line=line,
                    caller_func=func,
                    sample=sample,
                )
            )
        finally:
            self._events_var.reset(token)

    # --------- origin markers ---------

    def _mark_origin(self, df: DataFrame, origin: Dict[str, Any]):
        self._origin_map[id(df)] = origin

    def _get_origin(self, df: DataFrame) -> Optional[Dict[str, Any]]:
        return self._origin_map.get(id(df))

    # --------- wrappers: DataFrameReader (spark.read.*) ---------

    def _wrap_reader_method(self, name: str):
        orig = getattr(DataFrameReader, name)

        @wraps(orig)
        def wrapper(self_reader, *args, **kwargs):
            result = orig(self_reader, *args, **kwargs)
            if self._active() and isinstance(result, DataFrame):
                label = f"spark.read.{name}"
                uri = _extract_uri_spark(label, args, kwargs)
                origin = {
                    "type": label,
                    "args": _safe_args(args),
                    "kwargs": _safe_kwargs(kwargs),
                    "uri": uri,
                }
                self._mark_origin(result, origin)
                self._emit("source", result, label, {"origin": origin, "uri": uri})
            return result

        self._orig[f"reader.{name}"] = orig
        setattr(DataFrameReader, name, wrapper)

    # --------- wrappers: SparkSession.sql / createDataFrame ---------

    def _wrap_spark_sql(self):
        orig = SparkSession.sql

        @wraps(orig)
        def wrapper(self_spark, sqlQuery, *args, **kwargs):
            result = orig(self_spark, sqlQuery, *args, **kwargs)
            if self._active() and isinstance(result, DataFrame):
                label = "spark.sql"
                origin = {
                    "type": label,
                    "sql": repr(sqlQuery)[:500],
                }
                self._mark_origin(result, origin)
                self._emit("source", result, label, {"origin": origin})
            return result

        self._orig["spark.sql"] = orig
        SparkSession.sql = wrapper

    def _wrap_spark_createDataFrame(self):
        orig = SparkSession.createDataFrame

        @wraps(orig)
        def wrapper(self_spark, *args, **kwargs):
            result = orig(self_spark, *args, **kwargs)
            if self._active() and isinstance(result, DataFrame):
                label = "spark.createDataFrame"
                origin = {"type": label}
                self._mark_origin(result, origin)
                self._emit("source", result, label, {"origin": origin})
            return result

        self._orig["spark.createDataFrame"] = orig
        SparkSession.createDataFrame = wrapper

    # --------- wrappers: DataFrame methods ---------

    def _wrap_df_method_df_out(self, name: str):
        orig = getattr(DataFrame, name)

        @wraps(orig)
        def wrapper(self_df: DataFrame, *args, **kwargs):
            out = orig(self_df, *args, **kwargs)
            if self._active() and isinstance(out, DataFrame):
                self._emit(
                    "op",
                    out,
                    f"df.{name}",
                    {
                        "input_df_id": id(self_df),
                        "input_origin": self._get_origin(self_df),
                        "args": _safe_args(args),
                        "kwargs": _safe_kwargs(kwargs),
                    },
                )
            return out

        self._orig[f"df.{name}"] = orig
        setattr(DataFrame, name, wrapper)

    def _wrap_df_transform(self):
        orig = DataFrame.transform

        @wraps(orig)
        def wrapper(self_df: DataFrame, func, *args, **kwargs):
            out = orig(self_df, func, *args, **kwargs)
            if self._active() and isinstance(out, DataFrame):
                self._emit(
                    "op",
                    out,
                    "df.transform",
                    {
                        "input_df_id": id(self_df),
                        "input_origin": self._get_origin(self_df),
                        "transform_func": getattr(func, "__name__", repr(func))[:200],
                        "args": _safe_args(args),
                        "kwargs": _safe_kwargs(kwargs),
                    },
                )
            return out

        self._orig["df.transform"] = orig
        DataFrame.transform = wrapper

    # --------- wrappers: df.groupBy ---------

    def _wrap_df_groupBy(self):
        orig = DataFrame.groupBy

        @wraps(orig)
        def wrapper(self_df: DataFrame, *args, **kwargs):
            gb = orig(self_df, *args, **kwargs)

            if self._active():
                group_id = uuid.uuid4().hex
                try:
                    setattr(gb, "_lineage_group_id", group_id)
                    setattr(gb, "_lineage_input_df", self_df)
                except Exception:
                    group_id = None

                self._emit(
                    "op",
                    self_df,
                    "df.groupBy",
                    {
                        "group_id": group_id,
                        "input_df_id": id(self_df),
                        "input_origin": self._get_origin(self_df),
                        "args": _safe_args(args),
                        "kwargs": _safe_kwargs(kwargs),
                    },
                )

            return gb

        self._orig["df.groupBy"] = orig
        DataFrame.groupBy = wrapper
        if hasattr(DataFrame, "groupby"):
            self._orig["df.groupby"] = getattr(DataFrame, "groupby")
            DataFrame.groupby = wrapper

    def _wrap_grouped_method_df_out(self, method_name: str):
        orig = getattr(GroupedData, method_name, None)
        if orig is None:
            return

        key = f"GroupedData.{method_name}"

        @wraps(orig)
        def wrapper(self_gb, *args, **kwargs):
            token = self._suppress_internal_var.set(True)
            try:
                out = orig(self_gb, *args, **kwargs)
            finally:
                self._suppress_internal_var.reset(token)

            if self._active() and isinstance(out, DataFrame):
                input_df = getattr(self_gb, "_lineage_input_df", None)
                input_df_id = id(input_df) if isinstance(input_df, DataFrame) else None
                group_id = getattr(self_gb, "_lineage_group_id", None)

                self._emit(
                    "op",
                    out,
                    f"groupBy.{method_name}",
                    {
                        "group_id": group_id,
                        "input_df_id": input_df_id,
                        "input_origin": self._get_origin(input_df)
                        if isinstance(input_df, DataFrame)
                        else None,
                        "args": _safe_args(args),
                        "kwargs": _safe_kwargs(kwargs),
                    },
                )
            return out

        self._orig[key] = orig
        setattr(GroupedData, method_name, wrapper)

    # --------- wrappers: DataFrameWriter (df.write.*) ---------

    def _wrap_writer_method(self, name: str):
        orig = getattr(DataFrameWriter, name)

        @wraps(orig)
        def wrapper(self_writer, *args, **kwargs):
            if self._active():
                source_df = getattr(self_writer, "_df", None)
                if isinstance(source_df, DataFrame):
                    label = f"df.write.{name}"
                    uri = _extract_uri_spark(label, args, kwargs)
                    self._emit(
                        "save",
                        source_df,
                        label,
                        {
                            "input_df_id": id(source_df),
                            "args": _safe_args(args),
                            "kwargs": _safe_kwargs(kwargs),
                            "uri": uri,
                        },
                    )
            return orig(self_writer, *args, **kwargs)

        self._orig[f"writer.{name}"] = orig
        setattr(DataFrameWriter, name, wrapper)

    # --------- install ---------

    def install(self):
        for r in ["csv", "parquet", "json", "orc", "text", "table", "jdbc", "xml", "load"]:
            if hasattr(DataFrameReader, r):
                self._wrap_reader_method(r)

        self._wrap_spark_sql()
        self._wrap_spark_createDataFrame()

        for m in [
            "select",
            "selectExpr",
            "filter",
            "where",
            "withColumn",
            "withColumns",
            "withColumnRenamed",
            "withColumnsRenamed",
            "drop",
            "dropna",
            "fillna",
            "replace",
            "join",
            "crossJoin",
            "union",
            "unionAll",
            "unionByName",
            "intersect",
            "intersectAll",
            "subtract",
            "exceptAll",
            "distinct",
            "dropDuplicates",
            "drop_duplicates",
            "sort",
            "orderBy",
            "limit",
            "offset",
            "sample",
            "alias",
            "toDF",
            "coalesce",
            "repartition",
            "repartitionByRange",
            "cache",
            "persist",
            "unpivot",
            "melt",
            "transpose",
            "hint",
        ]:
            if hasattr(DataFrame, m):
                self._wrap_df_method_df_out(m)

        if hasattr(DataFrame, "transform"):
            self._wrap_df_transform()

        self._wrap_df_groupBy()

        for m in ["agg", "count", "sum", "avg", "mean", "min", "max", "pivot", "apply"]:
            if hasattr(GroupedData, m):
                self._wrap_grouped_method_df_out(m)

        for s in [
            "csv",
            "parquet",
            "json",
            "orc",
            "text",
            "xml",
            "save",
            "saveAsTable",
            "insertInto",
            "jdbc",
        ]:
            if hasattr(DataFrameWriter, s):
                self._wrap_writer_method(s)

    # --------- "run scope" ---------

    def run(
        self,
        fn: Callable,
        *args,
        decorator_caller: Tuple[Optional[str], Optional[int], Optional[str]] | None = None,
        **kwargs,
    ) -> Tuple[Any, List[DFEvent]]:
        events: List[DFEvent] = []
        token_e = self._events_var.set(events)
        token_s = self._seq_var.set(0)
        self._origin_map.clear()

        caller_info = decorator_caller or self._find_user_caller()

        try:
            for df in extract_dfs(args, kwargs, DataFrame):
                self._emit(
                    "input", df, "input", {"origin": self._get_origin(df)}, caller_info=caller_info
                )

            out = fn(*args, **kwargs)

            if isinstance(out, DataFrame):
                self._emit(
                    "return",
                    out,
                    "return",
                    {"input_df_id": id(out), "origin": self._get_origin(out)},
                    caller_info=caller_info,
                )
            else:
                for df in extract_dfs((out,), {}, DataFrame):
                    self._emit(
                        "return",
                        df,
                        "return_nested",
                        {"input_df_id": id(df), "origin": self._get_origin(df)},
                        caller_info=caller_info,
                    )

            return out, events

        finally:
            self._events_var.reset(token_e)
            self._seq_var.reset(token_s)


# =========================
# Singleton + public decorator
# =========================

_TRACER_LOCK = threading.Lock()
_TRACER: Optional[PySparkLineageTracer] = None
_TRACER_INSTALLED = False


def trace_pyspark_lineage(
    *,
    db_path: str | Path = "lineage.db",
    project_root: str | Path | None = None,
    sample_rows: int = 0,
) -> Callable:
    """Decorator for tracing PySpark DataFrame lineage.

    Usage::

        @trace_pyspark_lineage(db_path=".traceloom/lineage.db", sample_rows=3)
        def my_pipeline(spark):
            df = spark.read.csv("data.csv", header=True)
            ...

    Note: PySpark row counts are not computed by default (expensive).
    Shape is reported as (None, num_columns).
    """
    db_path = Path(db_path)

    def deco(fn: Callable):
        nonlocal project_root

        if project_root is None:
            project_root_local = auto_project_root(fn)
        else:
            project_root_local = Path(project_root)

        @wraps(fn)
        def wrapper(*args, **kwargs):
            global _TRACER, _TRACER_INSTALLED

            with _TRACER_LOCK:
                if _TRACER is None:
                    _TRACER = PySparkLineageTracer(
                        project_root=project_root_local, sample_rows=sample_rows
                    )
                if not _TRACER_INSTALLED:
                    _TRACER.install()
                    _TRACER_INSTALLED = True

            stack = inspect.stack()
            caller_info = None
            if len(stack) > 1:
                fi = stack[1]
                caller_info = (fi.filename, fi.lineno, fi.function)

            run_id = uuid.uuid4().hex
            started = time.time()

            events: List[DFEvent] = []
            status = "ok"
            err: Optional[Dict[str, Any]] = None

            try:
                out, events = _TRACER.run(fn, *args, **kwargs, decorator_caller=caller_info)
                return out
            except Exception as e:
                status = "error"
                err = {"type": type(e).__name__, "message": str(e)}
                raise
            finally:
                ended = time.time()

                record = build_record(
                    fn=fn,
                    run_id=run_id,
                    status=status,
                    error=err,
                    project_root=str(_TRACER.project_root) if _TRACER else str(project_root_local),
                    started=started,
                    ended=ended,
                    events=events or [],
                )

                fp = io_fingerprint(fn, events or [])
                feed_lineage_duckdb(db_path, record, json_path=None, io_fingerprint=fp)

        return wrapper

    return deco
