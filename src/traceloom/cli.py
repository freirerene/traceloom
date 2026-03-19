"""
Traceloom CLI - Data lineage tracking and visualization for pandas.

Usage:
    traceloom viz [--db PATH] [--port PORT]    Launch the lineage visualization server
    traceloom export [--db PATH] [--out PATH]  Export lineage data to JSON
"""

from __future__ import annotations

import argparse
import json
import sys
from pathlib import Path

from traceloom.server.visualize import (
    serve_visualization,
    serve_reactflow_visualization,
    export_lineage_data,
    generate_html,
)


def get_default_db_path() -> Path:
    """Get the default database path."""
    return Path.cwd() / ".traceloom" / "lineage.db"


def cmd_viz(args: argparse.Namespace) -> int:
    """Launch the visualization server."""
    db_path = Path(args.db) if args.db else get_default_db_path()

    if not db_path.exists():
        print(f"Database not found: {db_path}")
        print("Run a pipeline first to generate lineage data.")
        return 1

    try:
        if args.reactflow:
            port = args.port if args.port != 8765 else 8000
            serve_reactflow_visualization(
                db_path,
                port=port,
                frontend_port=args.frontend_port,
            )
        else:
            serve_visualization(db_path, port=args.port)
    except KeyboardInterrupt:
        print("\nGoodbye!")
    return 0


def cmd_export(args: argparse.Namespace) -> int:
    """Export lineage data to JSON or HTML."""
    db_path = Path(args.db) if args.db else get_default_db_path()

    if not db_path.exists():
        print(f"Database not found: {db_path}")
        return 1

    data = export_lineage_data(db_path)

    if args.html:
        output_path = Path(args.out) if args.out else Path("lineage.html")
        generate_html(data, output_path)
        print(f"Visualization saved to: {output_path}")
        print(f"Open this file in a web browser to view the lineage graph.")
    else:
        output_path = Path(args.out) if args.out else Path("lineage.json")
        output_path.write_text(json.dumps(data, indent=2, default=str), encoding="utf-8")
        print(f"Lineage data exported to: {output_path}")
        print(f"  Nodes: {len(data['nodes'])}")
        print(f"  Edges: {len(data['edges'])}")
        if data.get("run"):
            print(f"  Run: {data['run']['function']}() - {data['run']['status']}")

    return 0


def main() -> int:
    """Main CLI entry point."""
    parser = argparse.ArgumentParser(
        prog="traceloom",
        description="Traceloom - Data lineage tracking and visualization for pandas",
        formatter_class=argparse.RawDescriptionHelpFormatter,
        epilog="""
Examples:
    traceloom viz                              Launch D3 visualization with default DB
    traceloom viz --reactflow                  Launch ReactFlow visualization (modern UI)
    traceloom viz --db ./custom/lineage.db     Use custom database path
    traceloom viz --port 8080                  Use custom port
    traceloom export                           Export to lineage.json
    traceloom export --html                    Export to lineage.html
    traceloom export --out my_lineage.html --html
        """,
    )

    subparsers = parser.add_subparsers(dest="command", help="Available commands")

    # viz command
    viz_parser = subparsers.add_parser(
        "viz", help="Launch the interactive lineage visualization server"
    )
    viz_parser.add_argument(
        "--db",
        type=str,
        help="Path to the DuckDB database (default: .traceloom/lineage.db)",
    )
    viz_parser.add_argument(
        "--port",
        type=int,
        default=8765,
        help="Port for the visualization server (default: 8765 for D3, 8000 for ReactFlow)",
    )
    viz_parser.add_argument(
        "--reactflow",
        action="store_true",
        help="Use the ReactFlow visualization instead of D3 (default: False)",
    )
    viz_parser.add_argument(
        "--frontend-port",
        type=int,
        default=5173,
        help="Port for the Vite frontend server (only for ReactFlow, default: 5173)",
    )
    viz_parser.set_defaults(func=cmd_viz)

    # export command
    export_parser = subparsers.add_parser("export", help="Export lineage data to JSON or HTML")
    export_parser.add_argument(
        "--db",
        type=str,
        help="Path to the DuckDB database (default: .traceloom/lineage.db)",
    )
    export_parser.add_argument("--out", "-o", type=str, help="Output file path")
    export_parser.add_argument(
        "--html",
        action="store_true",
        help="Export as HTML visualization instead of JSON",
    )
    export_parser.set_defaults(func=cmd_export)

    args = parser.parse_args()

    if not args.command:
        parser.print_help()
        return 0

    return args.func(args)


if __name__ == "__main__":
    sys.exit(main())
