"""Polars lineage tracer - monkey-patches Polars to capture DataFrame operations."""

from __future__ import annotations

import inspect
import threading
import time
import uuid
from contextvars import ContextVar
from functools import wraps
from pathlib import Path
from typing import Any, Callable, Dict, List, Optional, Tuple

import polars as pl

from traceloom.db import feed_lineage_duckdb
from traceloom.tracers._base import (
    DFEvent,
    auto_project_root,
    build_record,
    extract_dfs,
    extract_uri,
    input_df_ids,
    io_fingerprint,
    safe_args,
    safe_kwargs,
)


class PolarsLineageTracer:
    def __init__(self, project_root: str | Path, sample_rows: int = 0):
        self.project_root = Path(project_root).resolve()
        self._events_var: ContextVar[Optional[List[DFEvent]]] = ContextVar(
            "pl_df_events", default=None
        )
        self._seq_var: ContextVar[int] = ContextVar("pl_df_events_seq", default=0)
        self._sample_rows = sample_rows

        self._suppress_internal_var: ContextVar[bool] = ContextVar(
            "pl_df_suppress_internal", default=False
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
        df: pl.DataFrame,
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
            if self._sample_rows > 0 and isinstance(df, pl.DataFrame):
                try:
                    sample = df.head(self._sample_rows).to_dicts()
                except Exception:
                    sample = None

            evs.append(
                DFEvent(
                    seq=self._next_seq(),
                    ts=time.time(),
                    kind=kind,
                    df_id=id(df),
                    df_shape=getattr(df, "shape", None),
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

    def _mark_origin(self, df: pl.DataFrame, origin: Dict[str, Any]):
        self._origin_map[id(df)] = origin

    def _get_origin(self, df: pl.DataFrame) -> Optional[Dict[str, Any]]:
        return self._origin_map.get(id(df))

    # --------- wrappers (pl.*) ---------

    def _wrap_pl_reader(self, name: str):
        orig = getattr(pl, name)

        @wraps(orig)
        def wrapper(*args, **kwargs):
            result = orig(*args, **kwargs)
            if self._active() and isinstance(result, pl.DataFrame):
                label = f"pl.{name}"
                uri = extract_uri(label, args, kwargs)
                origin = {
                    "type": label,
                    "args": safe_args(args, pl.DataFrame),
                    "kwargs": safe_kwargs(kwargs, pl.DataFrame),
                    "uri": uri,
                }
                self._mark_origin(result, origin)
                self._emit("source", result, label, {"origin": origin, "uri": uri})
            return result

        self._orig[f"pl.{name}"] = orig
        setattr(pl, name, wrapper)

    def _wrap_pl_func_df_out(self, name: str):
        orig = getattr(pl, name)

        @wraps(orig)
        def wrapper(*args, **kwargs):
            out = orig(*args, **kwargs)
            if self._active() and isinstance(out, pl.DataFrame):
                in_ids = input_df_ids(args, kwargs, pl.DataFrame)
                self._emit(
                    "op",
                    out,
                    f"pl.{name}",
                    {
                        "input_df_ids": in_ids,
                        "args": safe_args(args, pl.DataFrame),
                        "kwargs": safe_kwargs(kwargs, pl.DataFrame),
                    },
                )
            return out

        self._orig[f"pl.{name}"] = orig
        setattr(pl, name, wrapper)

    # --------- wrappers (df.*) ---------

    def _wrap_df_method_df_out(self, name: str):
        orig = getattr(pl.DataFrame, name)

        @wraps(orig)
        def wrapper(self_df: pl.DataFrame, *args, **kwargs):
            out = orig(self_df, *args, **kwargs)
            if self._active() and isinstance(out, pl.DataFrame):
                self._emit(
                    "op",
                    out,
                    f"df.{name}",
                    {
                        "input_df_id": id(self_df),
                        "input_origin": self._get_origin(self_df),
                        "args": safe_args(args, pl.DataFrame),
                        "kwargs": safe_kwargs(kwargs, pl.DataFrame),
                    },
                )
            return out

        self._orig[f"df.{name}"] = orig
        setattr(pl.DataFrame, name, wrapper)

    def _wrap_df_saver(self, name: str):
        orig = getattr(pl.DataFrame, name)

        @wraps(orig)
        def wrapper(self_df: pl.DataFrame, *args, **kwargs):
            if self._active():
                label = f"df.{name}"
                uri = extract_uri(label, args, kwargs)
                self._emit(
                    "save",
                    self_df,
                    label,
                    {
                        "input_df_id": id(self_df),
                        "args": safe_args(args, pl.DataFrame),
                        "kwargs": safe_kwargs(kwargs, pl.DataFrame),
                        "uri": uri,
                    },
                )
            return orig(self_df, *args, **kwargs)

        self._orig[f"df.{name}"] = orig
        setattr(pl.DataFrame, name, wrapper)

    def _wrap_df_getitem(self):
        orig = pl.DataFrame.__getitem__

        @wraps(orig)
        def wrapper(self_df: pl.DataFrame, key):
            out = orig(self_df, key)
            if self._active() and isinstance(out, pl.DataFrame):
                self._emit(
                    "op",
                    out,
                    "df.__getitem__",
                    {
                        "input_df_id": id(self_df),
                        "input_origin": self._get_origin(self_df),
                        "key_repr": repr(key)[:800],
                    },
                )
            return out

        self._orig["df.__getitem__"] = orig
        pl.DataFrame.__getitem__ = wrapper

    def _wrap_df_pipe(self):
        orig = pl.DataFrame.pipe

        @wraps(orig)
        def wrapper(self_df: pl.DataFrame, function, *args, **kwargs):
            out = orig(self_df, function, *args, **kwargs)
            if self._active() and isinstance(out, pl.DataFrame):
                self._emit(
                    "op",
                    out,
                    "df.pipe",
                    {
                        "input_df_id": id(self_df),
                        "input_origin": self._get_origin(self_df),
                        "pipe_func": getattr(function, "__name__", repr(function))[:200],
                        "args": safe_args(args, pl.DataFrame),
                        "kwargs": safe_kwargs(kwargs, pl.DataFrame),
                    },
                )
            return out

        self._orig["df.pipe"] = orig
        pl.DataFrame.pipe = wrapper

    def _wrap_df_group_by(self):
        orig = pl.DataFrame.group_by

        @wraps(orig)
        def wrapper(self_df: pl.DataFrame, *args, **kwargs):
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
                    "df.group_by",
                    {
                        "group_id": group_id,
                        "input_df_id": id(self_df),
                        "input_origin": self._get_origin(self_df),
                        "args": safe_args(args, pl.DataFrame),
                        "kwargs": safe_kwargs(kwargs, pl.DataFrame),
                    },
                )

            return gb

        self._orig["df.group_by"] = orig
        pl.DataFrame.group_by = wrapper

    def _wrap_groupby_method_df_out(self, groupby_cls, method_name: str):
        orig = getattr(groupby_cls, method_name, None)
        if orig is None:
            return

        key = f"{groupby_cls.__name__}.{method_name}"

        @wraps(orig)
        def wrapper(self_gb, *args, **kwargs):
            token = self._suppress_internal_var.set(True)
            try:
                out = orig(self_gb, *args, **kwargs)
            finally:
                self._suppress_internal_var.reset(token)

            if self._active() and isinstance(out, pl.DataFrame):
                input_df = getattr(self_gb, "_lineage_input_df", None)
                input_df_id = id(input_df) if isinstance(input_df, pl.DataFrame) else None
                group_id = getattr(self_gb, "_lineage_group_id", None)

                self._emit(
                    "op",
                    out,
                    f"group_by.{method_name}",
                    {
                        "group_id": group_id,
                        "input_df_id": input_df_id,
                        "input_origin": self._get_origin(input_df)
                        if isinstance(input_df, pl.DataFrame)
                        else None,
                        "args": safe_args(args, pl.DataFrame),
                        "kwargs": safe_kwargs(kwargs, pl.DataFrame),
                    },
                )
            return out

        self._orig[key] = orig
        setattr(groupby_cls, method_name, wrapper)

    # --------- install ---------

    def install(self):
        for r in [
            "read_csv",
            "read_parquet",
            "read_excel",
            "read_json",
            "read_ipc",
            "read_avro",
            "read_database",
        ]:
            if hasattr(pl, r):
                self._wrap_pl_reader(r)

        for f in ["concat"]:
            if hasattr(pl, f):
                self._wrap_pl_func_df_out(f)

        for m in [
            "select",
            "filter",
            "with_columns",
            "rename",
            "drop",
            "drop_nulls",
            "fill_null",
            "fill_nan",
            "cast",
            "sort",
            "reverse",
            "head",
            "tail",
            "sample",
            "slice",
            "unique",
            "join",
            "join_asof",
            "explode",
            "pivot",
            "unpivot",
            "shift",
            "clone",
        ]:
            if hasattr(pl.DataFrame, m):
                self._wrap_df_method_df_out(m)

        self._wrap_df_getitem()

        if hasattr(pl.DataFrame, "pipe"):
            self._wrap_df_pipe()
        self._wrap_df_group_by()

        try:
            from polars import GroupBy

            self._wrap_groupby_method_df_out(GroupBy, "agg")
            self._wrap_groupby_method_df_out(GroupBy, "map_groups")
        except (ImportError, AttributeError):
            pass

        for s in [
            "write_csv",
            "write_parquet",
            "write_json",
            "write_ndjson",
            "write_ipc",
            "write_avro",
            "write_excel",
            "write_database",
        ]:
            if hasattr(pl.DataFrame, s):
                self._wrap_df_saver(s)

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
            for df in extract_dfs(args, kwargs, pl.DataFrame):
                self._emit(
                    "input", df, "input", {"origin": self._get_origin(df)}, caller_info=caller_info
                )

            out = fn(*args, **kwargs)

            if isinstance(out, pl.DataFrame):
                self._emit(
                    "return",
                    out,
                    "return",
                    {"input_df_id": id(out), "origin": self._get_origin(out)},
                    caller_info=caller_info,
                )
            else:
                for df in extract_dfs((out,), {}, pl.DataFrame):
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
_TRACER: Optional[PolarsLineageTracer] = None
_TRACER_INSTALLED = False


def trace_polars_lineage(
    *,
    db_path: str | Path = "lineage.db",
    project_root: str | Path | None = None,
    sample_rows: int = 0,
) -> Callable:
    """Decorator for tracing Polars DataFrame lineage.

    Usage::

        @trace_polars_lineage(db_path=".traceloom/lineage.db", sample_rows=3)
        def my_pipeline():
            df = pl.read_csv("data.csv")
            ...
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
                    _TRACER = PolarsLineageTracer(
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
