# Traceloom

Automatic data lineage tracking and visualization for Python dataframe pipelines.

Traceloom traces how your DataFrames flow through your code -- where they come from,
how they're transformed, and where they're saved -- with a single decorator.
It stores lineage in a local DuckDB database and provides an interactive visualization
to explore data flow across scripts.

## Features

- **Zero-config tracing** -- add a decorator to your functions, run your code normally
- **Pandas support** with optional Polars and PySpark tracers
- **Cross-script stitching** -- traces flow through pickle/CSV/parquet files across runs
- **Helper function collapsing** -- internal operations in utility functions are collapsed into single nodes
- **Interactive ReactFlow visualization** with drag-and-drop, filtering, and node details
- **Static HTML export** using D3.js (no server needed)
- **DuckDB storage** -- lightweight, single-file database, no external services

## Demo

https://github.com/user-attachments/assets/5f62c0bb-128e-40fe-b4d0-c6e97d54fefd


## Installation

```bash
pip install traceloom
```

With optional backends:

```bash
pip install traceloom[polars]      # Polars support
pip install traceloom[pyspark]     # PySpark support
pip install traceloom[all]         # Everything
```

## Quick start

Add the `@trace_pandas_lineage` decorator to functions in your pipeline:

```python
import pandas as pd
from traceloom import trace_pandas_lineage

@trace_pandas_lineage(db_path=".traceloom/lineage.db", sample_rows=5)
def process_data():
    df = pd.read_csv("input.csv")
    clean = df.dropna().rename(columns={"old": "new"})
    clean.to_csv("output.csv", index=False)

process_data()
```

Then visualize:

```bash
traceloom viz --reactflow --db .traceloom/lineage.db
```

## How it works

1. The decorator monkey-patches pandas (read/write/transform methods) while your function runs.
2. Each DataFrame operation is recorded as an event with its caller location, shape, and relationships.
3. Events are stored in a DuckDB database grouped by run.
4. The visualization builds a DAG from these events, stitching across runs via shared file URIs.

### Multi-script pipelines

Traceloom tracks data flowing across scripts through intermediate files. If script A writes
a pickle and script B reads it, the visualization connects them automatically:

```python
# load_data.py
@trace_pandas_lineage(db_path=".traceloom/lineage.db")
def load():
    df = pd.read_csv("raw.csv")
    df = transform(df)
    with open("intermediate.pkl", "wb") as f:
        pickle.dump(df, f)

# process.py
@trace_pandas_lineage(db_path=".traceloom/lineage.db")
def process():
    with open("intermediate.pkl", "rb") as f:
        df = pickle.load(f)
    result = df.query("value > 0")
    result.to_parquet("final.parquet")
```

### Helper function collapsing

When your decorated function calls helper functions that perform multiple pandas operations,
Traceloom collapses them into a single node labeled with the function name:

```python
# helpers.py
def clean_columns(df):
    df = df.rename(columns=str.lower)
    df = df.drop(columns=["unused"])
    df = df.fillna(0)
    return df

# pipeline.py
@trace_pandas_lineage(db_path=".traceloom/lineage.db")
def run():
    df = pd.read_csv("data.csv")
    df = clean_columns(df)  # shown as single "clean_columns" node
    df.to_csv("clean.csv", index=False)
```

## CLI

```
traceloom viz [OPTIONS]        Launch interactive visualization
traceloom export [OPTIONS]     Export lineage data

Options:
  --db PATH              Path to DuckDB database (default: .traceloom/lineage.db)
  --port PORT            Server port (default: 8000 for ReactFlow, 8765 for D3)
  --reactflow            Use ReactFlow visualization (default: D3)
  --html                 Export as self-contained HTML (with --export)
  -o, --out PATH         Output file path (with --export)
```

## Tracked operations

### Sources
`pd.read_csv`, `pd.read_parquet`, `pd.read_excel`, `pd.read_json`, `pd.read_sql`,
`pd.read_feather`, `pd.read_pickle`, `pickle.load`, `pd.DataFrame()`

### Transforms
`df.merge`, `df.join`, `df.rename`, `df.drop`, `df.dropna`, `df.fillna`, `df.astype`,
`df.sort_values`, `df.reset_index`, `df.set_index`, `df.query`, `df.assign`, `df.copy`,
`df.head`, `df.tail`, `df.sample`, `df.apply`, `df.pipe`, `df.groupby().agg()`,
`df[...]`, `df.loc[...]`, `df.iloc[...]`, `pd.concat`, `pd.merge`

### Outputs
`df.to_csv`, `df.to_parquet`, `df.to_excel`, `df.to_json`, `df.to_feather`,
`df.to_pickle`, `df.to_sql`, `pickle.dump`

## Configuration

| Parameter | Default | Description |
|-----------|---------|-------------|
| `db_path` | `"lineage.db"` | Path to the DuckDB database file |
| `project_root` | auto-detected | Root directory for resolving caller file paths |
| `sample_rows` | `0` | Number of sample rows to store per event (0 = disabled) |

## Development

```bash
git clone https://github.com/traceloom/traceloom.git
cd traceloom
pip install -e ".[dev]"

# Frontend (requires Node.js)
cd frontend
npm install
npm run build   # builds to src/traceloom/static/
```

## License

MIT
