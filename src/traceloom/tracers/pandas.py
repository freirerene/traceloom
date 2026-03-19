"""Pandas lineage tracer - monkey-patches pandas to capture DataFrame operations."""

from __future__ import annotations

import inspect
import threading
import time
import uuid
from contextvars import ContextVar
from functools import wraps
from pathlib import Path
from typing import Any, Callable, Dict, List, Optional, Tuple

import pandas as pd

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


class PandasLineageTracer:
    def __init__(self, project_root: str | Path, sample_rows: int = 0):
        self.project_root = Path(project_root).resolve()
        self._events_var: ContextVar[Optional[List[DFEvent]]] = ContextVar(
            "df_events", default=None
        )
        self._seq_var: ContextVar[int] = ContextVar("df_events_seq", default=0)
        self._sample_rows = sample_rows

        self._suppress_internal_var: ContextVar[bool] = ContextVar(
            "df_suppress_internal", default=False
        )

        # Tracks the current pending helper-function call for collapsing.
        # When pandas operations happen inside a helper function (called from
        # the decorated function), we collect them and emit a single collapsed
        # event per helper call instead of one event per pandas operation.
        self._pending_helper_var: ContextVar[Optional[Dict[str, Any]]] = ContextVar(
            "df_pending_helper", default=None
        )

        self._orig: Dict[str, Any] = {}
        self._ORIGIN_KEY = "_lineage_origin"
        self._GROUP_ID_KEY = "_lineage_group_id"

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

    def _find_user_frames(self) -> List[Tuple[str, int, str]]:
        """Return all consecutive user-code frames, innermost first.

        Walks the call stack, skips tracer frames, collects consecutive
        user-code frames until hitting non-user code again.  The first
        element is the innermost user frame (where the pandas call
        actually happens, e.g. inside a helper), and the last element is
        the outermost user frame (the call site in the decorated function).
        """
        stack = inspect.stack()
        this_file = str(Path(__file__).resolve())

        user_frames: List[Tuple[str, int, str]] = []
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
                user_frames.append((fi.filename, fi.lineno, fi.function))
            elif found_user:
                break

        return user_frames

    def _find_user_caller(self) -> Tuple[Optional[str], Optional[int], Optional[str]]:
        """Return the outermost user-code frame (the decorated function's call site)."""
        frames = self._find_user_frames()
        if frames:
            return frames[-1]
        return None, None, None

    def _next_seq(self) -> int:
        s = self._seq_var.get() + 1
        self._seq_var.set(s)
        return s

    def _flush_pending_helper(self, evs: List[DFEvent]):
        """Emit a single collapsed event for a completed helper-function call."""
        pending = self._pending_helper_var.get()
        if pending is None:
            return

        self._pending_helper_var.set(None)

        sample = None
        if self._sample_rows > 0 and pending.get("last_df") is not None:
            try:
                sample = pending["last_df"].head(self._sample_rows).to_dict("records")
            except Exception:
                sample = None

        details: Dict[str, Any] = {
            "defined_in": pending["func_file"],
            "collapsed_ops": pending["op_labels"],
        }

        # Carry over the first input_df_id so the visualization can create
        # an edge FROM the previous node TO this collapsed node.
        if pending["first_input_df_id"] is not None:
            details["input_df_id"] = pending["first_input_df_id"]
        if pending["all_input_df_ids"]:
            details["input_df_ids"] = pending["all_input_df_ids"]
        if pending.get("all_df_ids"):
            details["tracked_df_ids"] = list(pending["all_df_ids"])
        if pending.get("uri"):
            details["uri"] = pending["uri"]
        if pending.get("origin"):
            details["origin"] = pending["origin"]

        evs.append(
            DFEvent(
                seq=self._next_seq(),
                ts=time.time(),
                kind=pending["first_kind"],
                df_id=pending["last_df_id"],
                df_shape=pending["last_shape"],
                label=pending["func_name"],
                details=details,
                caller_file=pending["caller_file"],
                caller_line=pending["caller_line"],
                caller_func=pending["caller_func"],
                sample=sample,
            )
        )

    def _emit(
        self,
        kind: str,
        df: pd.DataFrame,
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
                # Explicit caller (from run() for input/return events) — always direct.
                file, line, func = caller_info
                if file is None:
                    return
                self._flush_pending_helper(evs)
                self._emit_direct(evs, kind, df, label, details, file, line, func)
            else:
                frames = self._find_user_frames()
                if not frames:
                    return

                if len(frames) > 1:
                    # Inside a helper function — collapse.
                    self._emit_helper(evs, kind, df, label, details, frames)
                else:
                    # Direct code in the decorated function.
                    self._flush_pending_helper(evs)
                    file, line, func = frames[0]
                    self._emit_direct(evs, kind, df, label, details, file, line, func)
        finally:
            self._events_var.reset(token)

    def _emit_direct(
        self,
        evs: List[DFEvent],
        kind: str,
        df: pd.DataFrame,
        label: str,
        details: Dict[str, Any] | None,
        file: str,
        line: int,
        func: str,
    ):
        """Append a normal (non-collapsed) event."""
        sample = None
        if self._sample_rows > 0 and isinstance(df, pd.DataFrame):
            try:
                sample = df.head(self._sample_rows).to_dict("records")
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

    def _emit_helper(
        self,
        evs: List[DFEvent],
        kind: str,
        df: pd.DataFrame,
        label: str,
        details: Dict[str, Any] | None,
        frames: List[Tuple[str, int, str]],
    ):
        """Accumulate events inside a helper function for later collapsing."""
        innermost = frames[0]   # where the pandas op actually happens
        outermost = frames[-1]  # the call site in the decorated function
        helper_key = (outermost[0], outermost[1])  # (file, line)

        pending = self._pending_helper_var.get()

        # If there's a pending helper from a DIFFERENT call site, flush it.
        if pending is not None and pending["key"] != helper_key:
            self._flush_pending_helper(evs)
            pending = None

        details = details or {}
        input_df_id = details.get("input_df_id")
        uri = details.get("uri")
        origin = details.get("origin")

        if pending is None:
            # Start tracking a new helper call.
            self._pending_helper_var.set({
                "key": helper_key,
                "func_name": innermost[2],  # helper function name
                "func_file": innermost[0],  # file where helper is defined
                "first_kind": kind,
                "first_input_df_id": input_df_id,
                "all_input_df_ids": [input_df_id] if input_df_id else [],
                "last_df_id": id(df),
                "last_df": df,
                "last_shape": getattr(df, "shape", None),
                "all_df_ids": {id(df)},
                "uri": uri,
                "origin": origin,
                "caller_file": outermost[0],
                "caller_line": outermost[1],
                "caller_func": outermost[2],
                "op_labels": [label],
            })
        else:
            # Update the existing pending helper.
            pending["last_df_id"] = id(df)
            pending["last_df"] = df
            pending["last_shape"] = getattr(df, "shape", None)
            pending["all_df_ids"].add(id(df))
            pending["op_labels"].append(label)
            if uri and not pending.get("uri"):
                pending["uri"] = uri
            if origin and not pending.get("origin"):
                pending["origin"] = origin
            if input_df_id and input_df_id not in pending["all_input_df_ids"]:
                pending["all_input_df_ids"].append(input_df_id)

    # --------- origin markers ---------

    def _mark_origin(self, df: pd.DataFrame, origin: Dict[str, Any]):
        df.attrs[self._ORIGIN_KEY] = origin

    def _get_origin(self, df: pd.DataFrame) -> Optional[Dict[str, Any]]:
        return df.attrs.get(self._ORIGIN_KEY)

    # --------- wrappers (pd.*) ---------

    def _wrap_pd_reader(self, name: str):
        orig = getattr(pd, name)

        @wraps(orig)
        def wrapper(*args, **kwargs):
            sup_token = self._suppress_internal_var.set(True)
            try:
                df = orig(*args, **kwargs)
            finally:
                self._suppress_internal_var.reset(sup_token)
            if self._active() and isinstance(df, pd.DataFrame):
                label = f"pd.{name}"
                uri = extract_uri(label, args, kwargs)
                origin = {
                    "type": label,
                    "args": safe_args(args, pd.DataFrame),
                    "kwargs": safe_kwargs(kwargs, pd.DataFrame),
                    "uri": uri,
                }
                self._mark_origin(df, origin)
                self._emit("source", df, label, {"origin": origin, "uri": uri})
            return df

        self._orig[f"pd.{name}"] = orig
        setattr(pd, name, wrapper)

    def _wrap_pd_func_df_out(self, name: str):
        orig = getattr(pd, name)

        @wraps(orig)
        def wrapper(*args, **kwargs):
            sup_token = self._suppress_internal_var.set(True)
            try:
                out = orig(*args, **kwargs)
            finally:
                self._suppress_internal_var.reset(sup_token)
            if self._active() and isinstance(out, pd.DataFrame):
                in_ids = input_df_ids(args, kwargs, pd.DataFrame)
                self._emit(
                    "op",
                    out,
                    f"pd.{name}",
                    {
                        "input_df_ids": in_ids,
                        "args": safe_args(args, pd.DataFrame),
                        "kwargs": safe_kwargs(kwargs, pd.DataFrame),
                    },
                )
            return out

        self._orig[f"pd.{name}"] = orig
        setattr(pd, name, wrapper)

    # --------- wrappers (df.*) ---------

    def _wrap_df_method_df_out(self, name: str):
        orig = getattr(pd.DataFrame, name)

        @wraps(orig)
        def wrapper(self_df: pd.DataFrame, *args, **kwargs):
            sup_token = self._suppress_internal_var.set(True)
            try:
                out = orig(self_df, *args, **kwargs)
            finally:
                self._suppress_internal_var.reset(sup_token)
            if self._active() and isinstance(out, pd.DataFrame):
                self._emit(
                    "op",
                    out,
                    f"df.{name}",
                    {
                        "input_df_id": id(self_df),
                        "input_origin": self._get_origin(self_df),
                        "args": safe_args(args, pd.DataFrame),
                        "kwargs": safe_kwargs(kwargs, pd.DataFrame),
                    },
                )
            return out

        self._orig[f"df.{name}"] = orig
        setattr(pd.DataFrame, name, wrapper)

    def _wrap_df_saver(self, name: str):
        orig = getattr(pd.DataFrame, name)

        @wraps(orig)
        def wrapper(self_df: pd.DataFrame, *args, **kwargs):
            if self._active():
                label = f"df.{name}"
                uri = extract_uri(label, args, kwargs)
                self._emit(
                    "save",
                    self_df,
                    label,
                    {
                        "input_df_id": id(self_df),
                        "args": safe_args(args, pd.DataFrame),
                        "kwargs": safe_kwargs(kwargs, pd.DataFrame),
                        "uri": uri,
                    },
                )
            sup_token = self._suppress_internal_var.set(True)
            try:
                return orig(self_df, *args, **kwargs)
            finally:
                self._suppress_internal_var.reset(sup_token)

        self._orig[f"df.{name}"] = orig
        setattr(pd.DataFrame, name, wrapper)

    def _wrap_df_getitem(self):
        orig = pd.DataFrame.__getitem__

        @wraps(orig)
        def wrapper(self_df: pd.DataFrame, key):
            sup_token = self._suppress_internal_var.set(True)
            try:
                out = orig(self_df, key)
            finally:
                self._suppress_internal_var.reset(sup_token)
            if self._active() and isinstance(out, pd.DataFrame):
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
        pd.DataFrame.__getitem__ = wrapper

    def _wrap_df_pipe(self):
        orig = pd.DataFrame.pipe

        @wraps(orig)
        def wrapper(self_df: pd.DataFrame, func, *args, **kwargs):
            sup_token = self._suppress_internal_var.set(True)
            try:
                out = orig(self_df, func, *args, **kwargs)
            finally:
                self._suppress_internal_var.reset(sup_token)
            if self._active() and isinstance(out, pd.DataFrame):
                self._emit(
                    "op",
                    out,
                    "df.pipe",
                    {
                        "input_df_id": id(self_df),
                        "input_origin": self._get_origin(self_df),
                        "pipe_func": getattr(func, "__name__", repr(func))[:200],
                        "args": safe_args(args, pd.DataFrame),
                        "kwargs": safe_kwargs(kwargs, pd.DataFrame),
                    },
                )
            return out

        self._orig["df.pipe"] = orig
        pd.DataFrame.pipe = wrapper

    def _wrap_df_apply(self):
        orig = pd.DataFrame.apply

        @wraps(orig)
        def wrapper(self_df: pd.DataFrame, func, *args, **kwargs):
            sup_token = self._suppress_internal_var.set(True)
            try:
                out = orig(self_df, func, *args, **kwargs)
            finally:
                self._suppress_internal_var.reset(sup_token)

            if self._active() and isinstance(out, pd.DataFrame):
                self._emit(
                    "op",
                    out,
                    "df.apply",
                    {
                        "input_df_id": id(self_df),
                        "input_origin": self._get_origin(self_df),
                        "apply_func": getattr(func, "__name__", repr(func))[:200],
                        "args": safe_args(args, pd.DataFrame),
                        "kwargs": safe_kwargs(kwargs, pd.DataFrame),
                    },
                )
            return out

        self._orig["df.apply"] = orig
        pd.DataFrame.apply = wrapper

    def _wrap_df_groupby(self):
        orig = pd.DataFrame.groupby

        @wraps(orig)
        def wrapper(self_df: pd.DataFrame, *args, **kwargs):
            sup_token = self._suppress_internal_var.set(True)
            try:
                gb = orig(self_df, *args, **kwargs)
            finally:
                self._suppress_internal_var.reset(sup_token)

            if self._active():
                group_id = uuid.uuid4().hex
                try:
                    setattr(gb, self._GROUP_ID_KEY, group_id)
                except Exception:
                    group_id = None

                self._emit(
                    "op",
                    self_df,
                    "df.groupby",
                    {
                        "group_id": group_id,
                        "input_df_id": id(self_df),
                        "input_origin": self._get_origin(self_df),
                        "args": safe_args(args, pd.DataFrame),
                        "kwargs": safe_kwargs(kwargs, pd.DataFrame),
                    },
                )

            return gb

        self._orig["df.groupby"] = orig
        pd.DataFrame.groupby = wrapper

    def _wrap_groupby_method_df_out(self, groupby_cls, method_name: str):
        orig = getattr(groupby_cls, method_name, None)
        if orig is None:
            return

        key = f"{groupby_cls.__name__}.{method_name}"

        @wraps(orig)
        def wrapper(self_gb, *args, **kwargs):
            sup_token = self._suppress_internal_var.set(True)
            try:
                out = orig(self_gb, *args, **kwargs)
            finally:
                self._suppress_internal_var.reset(sup_token)

            if self._active() and isinstance(out, pd.DataFrame):
                input_df = getattr(self_gb, "obj", None)
                input_df_id = id(input_df) if isinstance(input_df, pd.DataFrame) else None
                group_id = getattr(self_gb, self._GROUP_ID_KEY, None)

                self._emit(
                    "op",
                    out,
                    f"groupby.{method_name}",
                    {
                        "group_id": group_id,
                        "input_df_id": input_df_id,
                        "input_origin": self._get_origin(input_df)
                        if isinstance(input_df, pd.DataFrame)
                        else None,
                        "args": safe_args(args, pd.DataFrame),
                        "kwargs": safe_kwargs(kwargs, pd.DataFrame),
                    },
                )
            return out

        self._orig[key] = orig
        setattr(groupby_cls, method_name, wrapper)

    def _wrap_loc_indexer_getitem(self, indexer_name: str = "loc"):
        try:
            if indexer_name == "loc":
                from pandas.core.indexing import _LocIndexer as IndexerClass  # type: ignore
            else:
                from pandas.core.indexing import _iLocIndexer as IndexerClass  # type: ignore
        except Exception:
            return

        orig = getattr(IndexerClass, "__getitem__", None)
        if orig is None:
            return

        @wraps(orig)
        def wrapper(self_idx, key):
            sup_token = self._suppress_internal_var.set(True)
            try:
                out = orig(self_idx, key)
            finally:
                self._suppress_internal_var.reset(sup_token)
            if self._active() and isinstance(out, pd.DataFrame):
                input_df = getattr(self_idx, "obj", None)
                self._emit(
                    "op",
                    out,
                    f"df.{indexer_name}.__getitem__",
                    {
                        "input_df_id": id(input_df) if isinstance(input_df, pd.DataFrame) else None,
                        "input_origin": self._get_origin(input_df)
                        if isinstance(input_df, pd.DataFrame)
                        else None,
                        "key_repr": repr(key)[:800],
                    },
                )
            return out

        self._orig[f"_{IndexerClass.__name__}.__getitem__"] = orig
        setattr(IndexerClass, "__getitem__", wrapper)

    # --------- wrappers (pickle) ---------

    def _find_dfs_in_obj(self, obj: Any) -> List[pd.DataFrame]:
        """Recursively find all DataFrames inside an arbitrary object."""
        found: List[pd.DataFrame] = []

        def walk(x, depth: int = 0):
            if depth > 5:
                return
            if isinstance(x, pd.DataFrame):
                found.append(x)
            elif isinstance(x, (list, tuple)):
                for item in x:
                    walk(item, depth + 1)
            elif isinstance(x, dict):
                for v in x.values():
                    walk(v, depth + 1)
            elif hasattr(x, "__dict__"):
                for v in vars(x).items():
                    walk(v[1], depth + 1)

        walk(obj)
        return found

    def _wrap_pickle_dump(self):
        import pickle

        orig = pickle.dump

        @wraps(orig)
        def wrapper(obj, file, *args, **kwargs):
            if self._active():
                uri = getattr(file, "name", None)
                dfs = self._find_dfs_in_obj(obj)
                for df in dfs:
                    self._emit(
                        "save",
                        df,
                        "pickle.dump",
                        {
                            "input_df_id": id(df),
                            "uri": uri,
                        },
                    )
            return orig(obj, file, *args, **kwargs)

        self._orig["pickle.dump"] = orig
        pickle.dump = wrapper

    def _wrap_pickle_load(self):
        import pickle

        orig = pickle.load

        @wraps(orig)
        def wrapper(file, *args, **kwargs):
            result = orig(file, *args, **kwargs)
            if self._active():
                uri = getattr(file, "name", None)
                dfs = self._find_dfs_in_obj(result)
                for df in dfs:
                    origin = {
                        "type": "pickle.load",
                        "uri": uri,
                    }
                    self._mark_origin(df, origin)
                    self._emit(
                        "source",
                        df,
                        "pickle.load",
                        {"origin": origin, "uri": uri},
                    )
            return result

        self._orig["pickle.load"] = orig
        pickle.load = wrapper

    # --------- wrappers (DataFrame constructor) ---------

    def _wrap_df_constructor(self):
        orig_init = pd.DataFrame.__init__

        @wraps(orig_init)
        def wrapper(self_df: pd.DataFrame, *args, **kwargs):
            orig_init(self_df, *args, **kwargs)
            if self._active() and not self._suppress_internal_var.get():
                in_ids = input_df_ids(args, kwargs, pd.DataFrame)
                self._emit(
                    "source" if not in_ids else "op",
                    self_df,
                    "pd.DataFrame",
                    {"input_df_ids": in_ids} if in_ids else {},
                )

        self._orig["df.__init__"] = orig_init
        pd.DataFrame.__init__ = wrapper

    # --------- install ---------

    def install(self):
        for r in [
            "read_csv",
            "read_parquet",
            "read_excel",
            "read_json",
            "read_feather",
            "read_pickle",
            "read_sql",
            "read_sql_query",
            "read_sql_table",
        ]:
            if hasattr(pd, r):
                self._wrap_pd_reader(r)

        for f in ["concat", "merge", "crosstab", "pivot_table"]:
            if hasattr(pd, f):
                self._wrap_pd_func_df_out(f)

        for m in [
            "assign",
            "merge",
            "join",
            "rename",
            "drop",
            "dropna",
            "fillna",
            "astype",
            "sort_values",
            "sort_index",
            "reset_index",
            "set_index",
            "query",
            "copy",
            "head",
            "tail",
            "sample",
        ]:
            if hasattr(pd.DataFrame, m):
                self._wrap_df_method_df_out(m)

        self._wrap_df_getitem()
        self._wrap_df_pipe()
        self._wrap_df_apply()
        self._wrap_df_groupby()
        self._wrap_loc_indexer_getitem("loc")
        self._wrap_loc_indexer_getitem("iloc")

        try:
            from pandas.core.groupby.generic import DataFrameGroupBy  # type: ignore

            self._wrap_groupby_method_df_out(DataFrameGroupBy, "apply")
            self._wrap_groupby_method_df_out(DataFrameGroupBy, "agg")
        except Exception:
            pass

        for s in [
            "to_csv",
            "to_parquet",
            "to_pickle",
            "to_excel",
            "to_json",
            "to_feather",
            "to_sql",
        ]:
            if hasattr(pd.DataFrame, s):
                self._wrap_df_saver(s)

        self._wrap_pickle_dump()
        self._wrap_pickle_load()
        self._wrap_df_constructor()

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
        token_h = self._pending_helper_var.set(None)

        caller_info = decorator_caller or self._find_user_caller()

        try:
            for df in extract_dfs(args, kwargs, pd.DataFrame):
                self._emit(
                    "input", df, "input", {"origin": self._get_origin(df)}, caller_info=caller_info
                )

            out = fn(*args, **kwargs)

            # Flush any pending helper before emitting return events.
            self._flush_pending_helper(events)

            if isinstance(out, pd.DataFrame):
                self._emit(
                    "return",
                    out,
                    "return",
                    {"input_df_id": id(out), "origin": self._get_origin(out)},
                    caller_info=caller_info,
                )
            else:
                for df in extract_dfs((out,), {}, pd.DataFrame):
                    self._emit(
                        "return",
                        df,
                        "return_nested",
                        {"input_df_id": id(df), "origin": self._get_origin(df)},
                        caller_info=caller_info,
                    )

            return out, events

        finally:
            # Flush any leftover pending helper (e.g. the last helper call
            # before an exception, or if the function returns inside a helper).
            self._flush_pending_helper(events)
            self._pending_helper_var.reset(token_h)
            self._events_var.reset(token_e)
            self._seq_var.reset(token_s)


# =========================
# Singleton + public decorator
# =========================

_TRACER_LOCK = threading.Lock()
_TRACER: Optional[PandasLineageTracer] = None
_TRACER_INSTALLED = False


def trace_pandas_lineage(
    *,
    db_path: str | Path = "lineage.db",
    project_root: str | Path | None = None,
    sample_rows: int = 0,
) -> Callable:
    """Decorator for tracing pandas DataFrame lineage.

    Usage::

        @trace_pandas_lineage(db_path=".traceloom/lineage.db", sample_rows=5)
        def process_data(input_path, output_path):
            df = pd.read_csv(input_path)
            processed = df.query("value > 0").assign(total=lambda x: x["a"] + x["b"])
            processed.to_parquet(output_path)
            return processed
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
                    _TRACER = PandasLineageTracer(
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
