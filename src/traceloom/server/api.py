"""FastAPI server for serving lineage data to the ReactFlow frontend."""

from __future__ import annotations

from pathlib import Path
from typing import Any, Dict, Optional

from fastapi import FastAPI, HTTPException
from fastapi.middleware.cors import CORSMiddleware
from fastapi.responses import FileResponse
from fastapi.staticfiles import StaticFiles

from traceloom.db import delete_node_positions, get_node_positions, save_node_positions
from traceloom.server.visualize import export_lineage_data

app = FastAPI(title="Traceloom Lineage API", version="0.1.0")

# Enable CORS for development
app.add_middleware(
    CORSMiddleware,
    allow_origins=["*"],
    allow_credentials=True,
    allow_methods=["*"],
    allow_headers=["*"],
)

# Global variable to store the database path
DB_PATH: Optional[Path] = None


def set_db_path(path: Path) -> None:
    """Set the database path for the API server."""
    global DB_PATH
    DB_PATH = path


@app.get("/api/health")
async def health_check() -> Dict[str, str]:
    """Health check endpoint."""
    return {"status": "ok", "version": "0.1.0"}


@app.get("/api/lineage")
async def get_lineage(run_id: Optional[str] = None) -> Dict[str, Any]:
    """Get lineage data from the database."""
    if DB_PATH is None or not DB_PATH.exists():
        raise HTTPException(
            status_code=404,
            detail=f"Database not found: {DB_PATH}",
        )

    try:
        data = export_lineage_data(DB_PATH, run_id=run_id)
        return data
    except Exception as e:
        raise HTTPException(
            status_code=500,
            detail=f"Failed to export lineage data: {str(e)}",
        )


@app.get("/api/runs")
async def get_runs() -> Dict[str, Any]:
    """Get list of all runs in the database."""
    if DB_PATH is None or not DB_PATH.exists():
        raise HTTPException(
            status_code=404,
            detail=f"Database not found: {DB_PATH}",
        )

    try:
        data = export_lineage_data(DB_PATH)
        return {"runs": data.get("runs", [])}
    except Exception as e:
        raise HTTPException(
            status_code=500,
            detail=f"Failed to get runs: {str(e)}",
        )


@app.get("/api/positions")
async def get_positions(view_key: str) -> Dict[str, Any]:
    """Get saved node positions for a view."""
    if DB_PATH is None:
        return {}
    try:
        return get_node_positions(DB_PATH, view_key)
    except Exception:
        return {}


@app.put("/api/positions")
async def put_positions(view_key: str, body: Dict[str, Dict[str, float]]) -> Dict[str, str]:
    """Save node positions for a view."""
    if DB_PATH is None:
        raise HTTPException(status_code=404, detail="Database not configured")
    try:
        save_node_positions(DB_PATH, view_key, body)
        return {"status": "ok"}
    except Exception as e:
        raise HTTPException(status_code=500, detail=str(e))


@app.delete("/api/positions")
async def delete_positions(view_key: str) -> Dict[str, str]:
    """Delete all saved positions for a view."""
    if DB_PATH is None:
        raise HTTPException(status_code=404, detail="Database not configured")
    try:
        delete_node_positions(DB_PATH, view_key)
        return {"status": "ok"}
    except Exception as e:
        raise HTTPException(status_code=500, detail=str(e))


# Mount static files (the bundled React build) if they exist
STATIC_DIR = Path(__file__).resolve().parent.parent / "static"
if STATIC_DIR.exists():
    app.mount("/", StaticFiles(directory=str(STATIC_DIR), html=True), name="static")

    @app.get("/")
    async def root() -> FileResponse:
        """Serve the React app."""
        return FileResponse(str(STATIC_DIR / "index.html"))
