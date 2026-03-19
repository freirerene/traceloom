"""Traceloom - Data lineage tracking and visualization for pandas, Polars, and PySpark."""

from traceloom.tracers.pandas import trace_pandas_lineage

__all__ = [
    "trace_pandas_lineage",
    "trace_polars_lineage",
    "trace_pyspark_lineage",
]


def __getattr__(name: str):
    if name == "trace_polars_lineage":
        from traceloom.tracers.polars import trace_polars_lineage

        return trace_polars_lineage
    if name == "trace_pyspark_lineage":
        from traceloom.tracers.pyspark import trace_pyspark_lineage

        return trace_pyspark_lineage
    raise AttributeError(f"module 'traceloom' has no attribute {name!r}")
