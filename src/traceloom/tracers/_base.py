"""Shared dataclass, record builder, and helpers used by all tracers."""

from __future__ import annotations

import hashlib
import inspect
import json
from dataclasses import asdict, dataclass
from pathlib import Path
from typing import Any, Callable, Dict, List, Optional, Tuple


# =========================
# Event dataclass
# =========================


@dataclass
class DFEvent:
    seq: int
    ts: float
    kind: str  # "input" | "source" | "op" | "save" | "return"
    df_id: int
    df_shape: Optional[Tuple[int, int]]
    label: str
    details: Dict[str, Any]
    caller_file: Optional[str]
    caller_line: Optional[int]
    caller_func: Optional[str]
    sample: Optional[List[Dict[str, Any]]] = None


# =========================
# URI extraction
# =========================


def extract_uri(label: str, args: tuple, kwargs: dict) -> str | None:
    """Extract file path/URI from common DataFrame I/O method arguments."""
    path_keywords = ("path", "path_or_buf", "filepath_or_buffer", "filename", "uri")

    for kw in path_keywords:
        if kw in kwargs and isinstance(kwargs[kw], (str, Path)):
            return str(kwargs[kw])

    if args and isinstance(args[0], (str, Path)):
        if label not in ("pd.concat", "pd.merge", "pl.concat"):
            return str(args[0])

    return None


# =========================
# Record builder
# =========================


def build_record(
    *,
    fn: Callable,
    run_id: str,
    status: str,
    error: Optional[Dict[str, Any]],
    project_root: str,
    started: float,
    ended: float,
    events: List[DFEvent],
) -> Dict[str, Any]:
    events_dict = [asdict(e) for e in events]

    first_seen: Dict[int, Dict[str, Any]] = {}
    for e in events_dict:
        dfid = e["df_id"]
        if dfid not in first_seen:
            first_seen[dfid] = e

    initial = []
    for dfid, e in first_seen.items():
        if e["kind"] in ("source", "input"):
            initial.append(
                {
                    "df_id": dfid,
                    "first_kind": e["kind"],
                    "origin": e["details"].get("origin"),
                    "where": _where(e),
                    "shape": e["df_shape"],
                }
            )

    intermediate_ops = []
    for e in events_dict:
        if e["kind"] == "op":
            intermediate_ops.append(
                {
                    "df_id": e["df_id"],
                    "op": e["label"],
                    "where": _where(e),
                    "shape": e["df_shape"],
                    "details": e["details"],
                }
            )

    final_returns = []
    final_saves = []
    for e in events_dict:
        if e["kind"] == "return":
            final_returns.append(
                {
                    "df_id": e["df_id"],
                    "where": _where(e),
                    "shape": e["df_shape"],
                    "origin": e["details"].get("origin"),
                }
            )
        elif e["kind"] == "save":
            final_saves.append(
                {
                    "df_id": e["df_id"],
                    "save": e["label"],
                    "where": _where(e),
                    "shape": e["df_shape"],
                    "details": e["details"],
                }
            )

    return {
        "run_id": run_id,
        "function": {"name": fn.__name__, "module": getattr(fn, "__module__", None)},
        "status": status,
        "error": error,
        "timing": {"started": started, "ended": ended, "duration_sec": ended - started},
        "project_root": project_root,
        "initial": initial,
        "intermediate_ops": intermediate_ops,
        "final": {"returns": final_returns, "saves": final_saves},
        "events": events_dict,
    }


def _where(e: Dict[str, Any]) -> Dict[str, Any]:
    return {
        "file": e.get("caller_file"),
        "line": e.get("caller_line"),
        "func": e.get("caller_func"),
    }


# =========================
# I/O fingerprint
# =========================


def io_fingerprint(fn: Callable, events: list) -> str:
    """Stable hash of a run's I/O signature for deduplication."""
    sources = sorted(
        {e.details.get("uri") for e in events if e.kind == "source" and e.details.get("uri")}
    )
    outputs = sorted(
        {e.details.get("uri") for e in events if e.kind == "save" and e.details.get("uri")}
    )
    fn_name = getattr(fn, "__name__", str(fn))
    payload = json.dumps({"fn": fn_name, "sources": sources, "outputs": outputs}, sort_keys=True)
    return hashlib.sha256(payload.encode()).hexdigest()


# =========================
# Project root detection
# =========================


def auto_project_root(fn: Callable) -> Path:
    """Find project root by walking up from the function's source file."""
    src = inspect.getsourcefile(fn)
    if not src:
        return Path.cwd().resolve()

    p = Path(src).resolve()
    for parent in [p.parent, *list(p.parents)]:
        if (parent / ".git").exists():
            return parent
        if (parent / "pyproject.toml").exists():
            return parent
        if (parent / "setup.cfg").exists():
            return parent
        if (parent / "setup.py").exists():
            return parent
    return Path.cwd().resolve()


# =========================
# Serialization helpers
# =========================


def safe_args(args, df_type=None):
    """Serialize function arguments, replacing DataFrames with metadata."""
    out = []
    for a in args:
        if df_type is not None and isinstance(a, df_type):
            out.append({"DataFrame": {"id": id(a), "shape": getattr(a, "shape", None)}})
        else:
            out.append(repr(a)[:300])
    return out


def safe_kwargs(kwargs, df_type=None):
    """Serialize keyword arguments, replacing DataFrames with metadata."""
    out = {}
    for k, v in kwargs.items():
        if df_type is not None and isinstance(v, df_type):
            out[k] = {"DataFrame": {"id": id(v), "shape": getattr(v, "shape", None)}}
        else:
            out[k] = repr(v)[:300]
    return out


def extract_dfs(args, kwargs, df_type):
    """Walk args/kwargs and collect all DataFrame instances."""
    found = []

    def walk(x):
        if isinstance(x, df_type):
            found.append(x)
        elif isinstance(x, dict):
            for v in x.values():
                walk(v)
        elif isinstance(x, (list, tuple, set)):
            for v in x:
                walk(v)

    walk(args)
    walk(kwargs)
    return found


def input_df_ids(args, kwargs, df_type) -> List[int]:
    """Collect object IDs of all DataFrames in args/kwargs."""
    ids: List[int] = []
    for a in args:
        if isinstance(a, df_type):
            ids.append(id(a))
    for v in kwargs.values():
        if isinstance(v, df_type):
            ids.append(id(v))
    return ids
