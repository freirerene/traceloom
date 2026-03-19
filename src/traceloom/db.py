import json
import random
import time
from pathlib import Path
from typing import Any, Dict, Iterable, List, Optional, Tuple

import duckdb


# DDL statements as a list - DuckDB doesn't support executescript
DDL_STATEMENTS = [
    """
    CREATE TABLE IF NOT EXISTS runs (
        run_id VARCHAR PRIMARY KEY,
        fn_name VARCHAR NOT NULL,
        fn_module VARCHAR,
        status VARCHAR NOT NULL,
        error_type VARCHAR,
        error_message VARCHAR,
        project_root VARCHAR,
        started_ts DOUBLE NOT NULL,
        ended_ts DOUBLE NOT NULL,
        duration_sec DOUBLE NOT NULL,
        json_path VARCHAR
    )
    """,
    "CREATE INDEX IF NOT EXISTS idx_runs_fn_time ON runs (fn_name, started_ts)",
    """
    CREATE TABLE IF NOT EXISTS events (
        run_id VARCHAR NOT NULL,
        seq INTEGER NOT NULL,
        ts DOUBLE NOT NULL,
        kind VARCHAR NOT NULL,
        label VARCHAR NOT NULL,
        df_id BIGINT NOT NULL,
        rows INTEGER,
        cols INTEGER,
        caller_file VARCHAR,
        caller_line INTEGER,
        caller_func VARCHAR,
        details_json VARCHAR NOT NULL DEFAULT '{}',
        sample_json VARCHAR,
        PRIMARY KEY (run_id, seq)
    )
    """,
    "CREATE INDEX IF NOT EXISTS idx_events_run_kind ON events (run_id, kind)",
    "CREATE INDEX IF NOT EXISTS idx_events_run_df ON events (run_id, df_id)",
    "CREATE INDEX IF NOT EXISTS idx_events_run_label ON events (run_id, label)",
    """
    CREATE TABLE IF NOT EXISTS event_inputs (
        run_id VARCHAR NOT NULL,
        event_seq INTEGER NOT NULL,
        input_df_id BIGINT NOT NULL,
        role VARCHAR NOT NULL DEFAULT 'input',
        group_id VARCHAR,
        PRIMARY KEY (run_id, event_seq, input_df_id, role)
    )
    """,
    "CREATE INDEX IF NOT EXISTS idx_event_inputs_run_input ON event_inputs (run_id, input_df_id)",
    """
    CREATE TABLE IF NOT EXISTS df_instances (
        run_id VARCHAR NOT NULL,
        df_id BIGINT NOT NULL,
        first_event_seq INTEGER NOT NULL,
        first_kind VARCHAR NOT NULL,
        first_label VARCHAR NOT NULL,
        first_ts DOUBLE NOT NULL,
        first_rows INTEGER,
        first_cols INTEGER,
        origin_json VARCHAR,
        PRIMARY KEY (run_id, df_id)
    )
    """,
    "CREATE INDEX IF NOT EXISTS idx_df_instances_run_firstseq ON df_instances (run_id, first_event_seq)",
    """
    CREATE TABLE IF NOT EXISTS node_positions (
        view_key VARCHAR NOT NULL,
        node_id VARCHAR NOT NULL,
        x DOUBLE NOT NULL,
        y DOUBLE NOT NULL,
        PRIMARY KEY (view_key, node_id)
    )
    """,
]


def _ensure_traceloom_dir(db_path: Path) -> Path:
    """Ensure the .traceloom directory exists and return the full db path."""
    if db_path.is_absolute():
        # If absolute path provided, use it directly but ensure parent exists
        db_path.parent.mkdir(parents=True, exist_ok=True)
        return db_path

    # Default: store in .traceloom folder relative to current working directory
    traceloom_dir = Path.cwd() / ".traceloom"
    traceloom_dir.mkdir(parents=True, exist_ok=True)
    return traceloom_dir / db_path.name


def feed_lineage_duckdb(
    db_path: str | Path,
    record: Dict[str, Any],
    *,
    json_path: str | Path | None = None,
    io_fingerprint: str | None = None,
    max_retries: int = 8,
    base_backoff_sec: float = 0.03,
) -> None:
    """
    Production-hardened ingestion of one run into DuckDB.

    - Creates schema if missing
    - Atomic per run (transaction)
    - Retries on concurrent write conflicts
    - Batch inserts for speed
    - Idempotent per run_id (deletes run first; cascades children)
    - Skips insert when io_fingerprint matches an existing successful run

    The database is stored in the .traceloom folder by default.
    """
    original_path = Path(db_path)
    db_path_full = _ensure_traceloom_dir(original_path)

    run_id = record["run_id"]
    jp = str(json_path) if json_path is not None else record.get("json_path")

    # Precompute rows outside the DB (keeps lock time low)
    run_row = _build_run_row(record, jp)
    event_rows, input_rows, instance_rows = _build_rows(record)

    last_err: Optional[Exception] = None

    for attempt in range(max_retries + 1):
        con = None
        try:
            con = duckdb.connect(str(db_path_full))

            # Create schema
            for ddl_stmt in DDL_STATEMENTS:
                con.execute(ddl_stmt)

            # Migrations: add columns that may be missing in older databases
            cols = con.execute("PRAGMA table_info('events')").fetchall()
            col_names = [c[1] for c in cols]
            if "sample_json" not in col_names:
                con.execute("ALTER TABLE events ADD COLUMN sample_json VARCHAR;")

            run_cols = con.execute("PRAGMA table_info('runs')").fetchall()
            run_col_names = [c[1] for c in run_cols]
            if "io_fingerprint" not in run_col_names:
                con.execute("ALTER TABLE runs ADD COLUMN io_fingerprint VARCHAR;")
                con.execute(
                    "CREATE INDEX IF NOT EXISTS idx_runs_fingerprint ON runs (io_fingerprint, status);"
                )

            # If we have a fingerprint, check whether an identical successful run exists.
            # If so, skip this insert entirely — nothing has changed.
            if io_fingerprint and record.get("status") == "ok":
                existing = con.execute(
                    "SELECT run_id FROM runs WHERE io_fingerprint = ? AND status = 'ok' LIMIT 1",
                    (io_fingerprint,),
                ).fetchone()
                if existing:
                    con.close()
                    return

            # One atomic transaction for everything in this run.
            con.begin()

            # Idempotency: wipe prior rows for this run_id (manual cascade since DuckDB doesn't support CASCADE)
            con.execute("DELETE FROM df_instances WHERE run_id = ?;", (run_id,))
            con.execute("DELETE FROM event_inputs WHERE run_id = ?;", (run_id,))
            con.execute("DELETE FROM events WHERE run_id = ?;", (run_id,))
            con.execute("DELETE FROM runs WHERE run_id = ?;", (run_id,))

            # Insert run (including io_fingerprint)
            con.execute(
                """
                INSERT INTO runs (
                    run_id, fn_name, fn_module, status, error_type, error_message, project_root,
                    started_ts, ended_ts, duration_sec, json_path, io_fingerprint
                ) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?);
                """,
                (*run_row, io_fingerprint),
            )

            # Insert events (batch)
            if event_rows:
                con.executemany(
                    """
                    INSERT INTO events (
                        run_id, seq, ts, kind, label,
                        df_id, rows, cols,
                        caller_file, caller_line, caller_func,
                        details_json, sample_json
                    ) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?);
                    """,
                    event_rows,
                )

            # Insert lineage edges (batch)
            if input_rows:
                con.executemany(
                    """
                    INSERT OR IGNORE INTO event_inputs (
                        run_id, event_seq, input_df_id, role, group_id
                    ) VALUES (?, ?, ?, ?, ?);
                    """,
                    input_rows,
                )

            # Insert df_instances (batch)
            if instance_rows:
                con.executemany(
                    """
                    INSERT INTO df_instances (
                        run_id, df_id, first_event_seq, first_kind, first_label, first_ts,
                        first_rows, first_cols, origin_json
                    ) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?);
                    """,
                    instance_rows,
                )

            con.commit()

            if con:
                con.close()
            return

        except Exception as e:
            # Ensure we rollback on error
            if con:
                try:
                    con.rollback()
                except Exception:
                    pass
                try:
                    con.close()
                except Exception:
                    pass

            last_err = e
            msg = str(e).lower()
            # DuckDB concurrency errors
            if (
                ("conflict" in msg)
                or ("locked" in msg)
                or ("busy" in msg)
                or ("could not acquire" in msg)
                or ("transaction" in msg and "abort" in msg)
            ):
                if attempt >= max_retries:
                    break
                # Exponential backoff + jitter
                sleep = base_backoff_sec * (2**attempt)
                sleep *= 0.85 + random.random() * 0.3
                time.sleep(sleep)
                continue
            raise  # Non-concurrency error, bubble up

    # If we got here, retries exhausted
    raise RuntimeError(
        f"Failed to ingest run_id={run_id} into DuckDB after {max_retries} retries. Last error: {last_err}"
    )


# -----------------------
# helpers
# -----------------------


def _build_run_row(record: Dict[str, Any], json_path: Optional[str]) -> Tuple[Any, ...]:
    fn = record.get("function") or {}
    timing = record.get("timing") or {}
    err = record.get("error") or {}

    def _to_float(val: Any, default: float = 0.0) -> float:
        if val is None:
            return default
        try:
            return float(val)
        except TypeError, ValueError:
            return default

    return (
        record["run_id"],
        fn.get("name"),
        fn.get("module"),
        record.get("status"),
        err.get("type"),
        err.get("message"),
        record.get("project_root"),
        _to_float(timing.get("started")),
        _to_float(timing.get("ended")),
        _to_float(timing.get("duration_sec")),
        json_path,
    )


def _build_rows(
    record: Dict[str, Any],
) -> Tuple[List[Tuple[Any, ...]], List[Tuple[Any, ...]], List[Tuple[Any, ...]]]:
    run_id = record["run_id"]
    events = record.get("events") or []

    event_rows: List[Tuple[Any, ...]] = []
    input_rows: List[Tuple[Any, ...]] = []

    # First-event per df_id
    first_by_df: Dict[int, Dict[str, Any]] = {}

    for e in events:
        seq = int(e["seq"])
        ts = float(e["ts"])
        kind = e["kind"]
        label = e["label"]
        df_id = int(e["df_id"])
        rows, cols = _shape_to_rows_cols(e.get("df_shape"))

        caller_file = e.get("caller_file")
        caller_line = e.get("caller_line")
        caller_func = e.get("caller_func")

        details = e.get("details") or {}
        details_json = json.dumps(details, ensure_ascii=False, default=str)

        sample = e.get("sample")
        sample_json = json.dumps(sample, ensure_ascii=False, default=str) if sample else None

        event_rows.append(
            (
                run_id,
                seq,
                ts,
                kind,
                label,
                df_id,
                rows,
                cols,
                caller_file,
                caller_line,
                caller_func,
                details_json,
                sample_json,
            )
        )

        # Lineage edges from details
        for in_id, role, group_id in _extract_inputs_from_details(details):
            input_rows.append((run_id, seq, int(in_id), role, group_id))

        # Track first seen event per df
        prev = first_by_df.get(df_id)
        if prev is None or seq < int(prev["seq"]):
            first_by_df[df_id] = e

    instance_rows: List[Tuple[Any, ...]] = []
    for df_id, e in first_by_df.items():
        seq = int(e["seq"])
        ts = float(e["ts"])
        kind = e["kind"]
        label = e["label"]
        rows, cols = _shape_to_rows_cols(e.get("df_shape"))

        details = e.get("details") or {}
        origin = details.get("origin")
        origin_json = (
            json.dumps(origin, ensure_ascii=False, default=str) if origin is not None else None
        )

        instance_rows.append((run_id, df_id, seq, kind, label, ts, rows, cols, origin_json))

    # De-dup input rows (event_inputs primary key already prevents duplicates,
    # but this reduces work)
    if input_rows:
        input_rows = list(dict.fromkeys(input_rows))

    return event_rows, input_rows, instance_rows


def _shape_to_rows_cols(shape: Any) -> Tuple[Optional[int], Optional[int]]:
    if isinstance(shape, (list, tuple)) and len(shape) == 2:
        try:
            return int(shape[0]), int(shape[1])
        except Exception:
            return None, None
    return None, None


def _extract_inputs_from_details(
    details: Dict[str, Any],
) -> List[Tuple[int, str, Optional[str]]]:
    """
    Returns list of (input_df_id, role, group_id).

    Supports:
      - input_df_id (single)
      - input_df_ids (list)
      - scans details["args"] and details["kwargs"] for {"DataFrame":{"id":...}}
    """
    out: List[Tuple[int, str, Optional[str]]] = []
    group_id = details.get("group_id")

    if isinstance(details.get("input_df_id"), int):
        out.append((details["input_df_id"], "input", group_id))

    if isinstance(details.get("input_df_ids"), list):
        for i, v in enumerate(details["input_df_ids"]):
            if isinstance(v, int):
                out.append((v, f"input[{i}]", group_id))

    scanned = set(in_id for in_id, _, _ in out)

    for in_id, role in _scan_df_ids(details.get("args"), prefix="arg"):
        if in_id not in scanned:
            out.append((in_id, role, group_id))
            scanned.add(in_id)

    for in_id, role in _scan_df_ids(details.get("kwargs"), prefix="kw"):
        if in_id not in scanned:
            out.append((in_id, role, group_id))
            scanned.add(in_id)

    return out


def _scan_df_ids(obj: Any, prefix: str) -> Iterable[Tuple[int, str]]:
    """
    Walk nested structures like:
      args = [{"DataFrame":{"id":123,"shape":[..]}} , ...]
      kwargs = {"right":{"DataFrame":{"id":456,...}}}
    """

    def walk(x: Any, path: str):
        if isinstance(x, dict):
            if (
                "DataFrame" in x
                and isinstance(x["DataFrame"], dict)
                and isinstance(x["DataFrame"].get("id"), int)
            ):
                yield (x["DataFrame"]["id"], f"{prefix}:{path}")
            else:
                for k, v in x.items():
                    yield from walk(v, f"{path}.{k}" if path else str(k))
        elif isinstance(x, list):
            for i, v in enumerate(x):
                yield from walk(v, f"{path}[{i}]")
        elif isinstance(x, tuple):
            for i, v in enumerate(x):
                yield from walk(v, f"{path}({i})")

    yield from walk(obj, "")


# -----------------------
# Node position persistence
# -----------------------


def get_node_positions(db_path: str | Path, view_key: str) -> Dict[str, Dict[str, float]]:
    """Return saved node positions for a view_key as {node_id: {x, y}}."""
    db_path_full = _ensure_traceloom_dir(Path(db_path))
    con = duckdb.connect(str(db_path_full))
    try:
        for ddl_stmt in DDL_STATEMENTS:
            con.execute(ddl_stmt)
        rows = con.execute(
            "SELECT node_id, x, y FROM node_positions WHERE view_key = ?",
            (view_key,),
        ).fetchall()
        return {row[0]: {"x": row[1], "y": row[2]} for row in rows}
    finally:
        con.close()


def save_node_positions(
    db_path: str | Path, view_key: str, positions: Dict[str, Dict[str, float]]
) -> None:
    """Upsert node positions for a view_key."""
    db_path_full = _ensure_traceloom_dir(Path(db_path))
    con = duckdb.connect(str(db_path_full))
    try:
        for ddl_stmt in DDL_STATEMENTS:
            con.execute(ddl_stmt)
        con.begin()
        for node_id, pos in positions.items():
            con.execute(
                """
                INSERT OR REPLACE INTO node_positions (view_key, node_id, x, y)
                VALUES (?, ?, ?, ?)
                """,
                (view_key, node_id, pos["x"], pos["y"]),
            )
        con.commit()
    except Exception:
        con.rollback()
        raise
    finally:
        con.close()


def delete_node_positions(db_path: str | Path, view_key: str) -> None:
    """Delete all saved positions for a view_key."""
    db_path_full = _ensure_traceloom_dir(Path(db_path))
    con = duckdb.connect(str(db_path_full))
    try:
        for ddl_stmt in DDL_STATEMENTS:
            con.execute(ddl_stmt)
        con.execute("DELETE FROM node_positions WHERE view_key = ?", (view_key,))
    finally:
        con.close()
