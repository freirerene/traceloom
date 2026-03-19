"""
Lineage visualization data exporter and server for Traceloom.

Provides a Monocle-like visualization of data lineage using D3.js.
"""

from __future__ import annotations

import json
import webbrowser
from pathlib import Path
from typing import Any, Dict, List, Optional

import duckdb


def export_lineage_data(
    db_path: Path,
    run_id: Optional[str] = None,
) -> Dict[str, Any]:
    """
    Export lineage data from DuckDB to a format suitable for visualization.
    Loads all runs to provide a global view, or a specific run if requested.
    """
    con = duckdb.connect(str(db_path))

    try:
        # Get all runs (or a specific run)
        if run_id:
            runs = con.execute(
                "SELECT run_id, fn_name, fn_module, status, started_ts, ended_ts, duration_sec FROM runs WHERE run_id = ?",
                (run_id,),
            ).fetchall()
        else:
            # For global view, get all runs
            runs = con.execute(
                "SELECT run_id, fn_name, fn_module, status, started_ts, ended_ts, duration_sec FROM runs ORDER BY started_ts ASC"
            ).fetchall()

        if not runs:
            return {"nodes": [], "edges": [], "runs": []}

        # Collect all run metadata
        run_map = {r[0]: r for r in runs}
        run_ids = list(run_map.keys())

        # Get all events for these runs
        events = con.execute(
            f"""
            SELECT run_id, seq, ts, kind, label, df_id, rows, cols, caller_file, caller_line, caller_func, details_json, sample_json
            FROM events
            WHERE run_id IN ({",".join(["?" for _ in run_ids])})
            ORDER BY ts ASC
            """,
            run_ids,
        ).fetchall()

        # Get all lineage edges
        lineage = con.execute(
            f"""
            SELECT run_id, event_seq, input_df_id, role, group_id
            FROM event_inputs
            WHERE run_id IN ({",".join(["?" for _ in run_ids])})
            """,
            run_ids,
        ).fetchall()

        # Global maps for stitching
        uri_to_node: Dict[str, List[str]] = {}  # uri -> [node_ids]

        nodes: List[Dict[str, Any]] = []
        edges: List[Dict[str, Any]] = []
        node_ids = set()

        # First pass: Build internal run graphs
        df_events: Dict[str, Dict[int, List[Dict]]] = {}  # run_id -> df_id -> [events]
        for event in events:
            (
                r_id,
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
            ) = event

            if r_id not in df_events:
                df_events[r_id] = {}
            if df_id not in df_events[r_id]:
                df_events[r_id][df_id] = []

            details = json.loads(details_json) if details_json else {}
            sample = json.loads(sample_json) if sample_json else None

            node_type = "intermediate"
            if kind in ("input", "source"):
                node_type = "source"
            elif kind in ("return", "save"):
                node_type = "output"
            elif kind == "op":
                node_type = "transform"

            df_events[r_id][df_id].append(
                {
                    "run_id": r_id,
                    "df_id": df_id,
                    "kind": kind,
                    "type": node_type,
                    "label": label,
                    "seq": seq,
                    "shape": [rows, cols] if rows is not None and cols is not None else None,
                    "timestamp": ts,
                    "caller": {"file": caller_file, "line": caller_line, "func": caller_func},
                    "details": details,
                    "sample": sample,
                    "uri": details.get("uri"),
                }
            )

        # Create nodes
        # Maps _out node IDs that share the same (run_id, uri) so they
        # can be merged into one canonical output node later.
        uri_out_canonical: Dict[str, str] = {}  # (r_id, uri) -> canonical _out id
        uri_out_redirects: Dict[str, str] = {}  # redundant _out id -> canonical id

        for r_id, run_dfs in df_events.items():
            run_info = run_map[r_id]
            for df_id, event_list in run_dfs.items():
                df_id_str = f"{r_id}_{df_id}"

                # Split events into main (non-output) and output events
                main_event = None
                output_events = []
                for e in event_list:
                    if e["kind"] in ("save", "return"):
                        output_events.append(e)
                    elif main_event is None:
                        main_event = e

                # Create main node only when there are non-output events.
                # When ALL events are saves/returns (e.g. an orphan
                # DataFrame whose only tracked operation is to_csv),
                # skip the main node to avoid duplicate OUT→OUT nodes.
                if main_event:
                    node_id = df_id_str
                    node_ids.add(node_id)
                    nodes.append(
                        {
                            "id": node_id,
                            "group": run_info[1],
                            **main_event,
                        }
                    )

                    if main_event.get("uri"):
                        uri = main_event["uri"]
                        uri_to_node.setdefault(uri, []).append(node_id)

                for i, out_event in enumerate(output_events):
                    out_id = f"{df_id_str}_out_{i}"
                    uri = out_event.get("uri")

                    # Merge output nodes with the same URI within the
                    # same run (e.g. pickle.dump writing N DataFrames
                    # to one file produces N save events — show one node).
                    if uri:
                        merge_key = f"{r_id}:{uri}"
                        if merge_key in uri_out_canonical:
                            # Redirect this _out node to the canonical one.
                            uri_out_redirects[out_id] = uri_out_canonical[merge_key]
                            continue
                        uri_out_canonical[merge_key] = out_id

                    node_ids.add(out_id)
                    nodes.append({"id": out_id, "group": run_info[1], **out_event})

                    # Connect the main DF node to its output node
                    # (only if a real main node exists).
                    if main_event:
                        edges.append(
                            {
                                "source": df_id_str,
                                "target": out_id,
                                "role": "output_flow",
                                "label": out_event["label"],
                            }
                        )

                    if uri:
                        uri_to_node.setdefault(uri, []).append(out_id)

        # Build alias map from collapsed helper events: if a collapsed event
        # lists tracked_df_ids, any of those df_ids should resolve to the
        # collapsed event's node (so orphan outputs can be connected).
        df_id_alias: Dict[str, str] = {}  # "{r_id}_{aliased_df_id}" -> canonical node_id
        for node in nodes:
            details = node.get("details") or {}
            tracked = details.get("tracked_df_ids")
            if tracked:
                canonical = node["id"]
                r_id = node["run_id"]
                for tid in tracked:
                    alias_key = f"{r_id}_{tid}"
                    if alias_key != canonical:
                        df_id_alias[alias_key] = canonical

        # For orphan output nodes (no main_event), try to connect via alias
        for r_id, run_dfs in df_events.items():
            run_info = run_map[r_id]
            for df_id, event_list in run_dfs.items():
                df_id_str = f"{r_id}_{df_id}"

                has_main = any(e["kind"] not in ("save", "return") for e in event_list)
                if has_main:
                    continue  # already connected

                alias_target = df_id_alias.get(df_id_str)
                if alias_target and alias_target in node_ids:
                    for i, e in enumerate(event_list):
                        if e["kind"] in ("save", "return"):
                            out_id = f"{df_id_str}_out_{i}"
                            resolved = uri_out_redirects.get(out_id, out_id)
                            if resolved in node_ids:
                                edges.append(
                                    {
                                        "source": alias_target,
                                        "target": resolved,
                                        "role": "output_flow",
                                        "label": e["label"],
                                    }
                                )

        # Build edges from lineage
        # Internal run connections
        seq_to_node: Dict[str, Dict[int, List[str]]] = {}  # run_id -> seq -> [node_ids]
        df_output_counters: Dict[str, Dict[int, int]] = {}  # run_id -> df_id -> count

        for r_id, run_dfs in df_events.items():
            seq_to_node[r_id] = {}
            df_output_counters[r_id] = {}
            for df_id, event_list in run_dfs.items():
                for e in event_list:
                    seq = e["seq"]
                    if seq not in seq_to_node[r_id]:
                        seq_to_node[r_id][seq] = []

                    if e["kind"] in ("save", "return"):
                        count = df_output_counters[r_id].get(df_id, 0)
                        df_output_counters[r_id][df_id] = count + 1
                        raw_id = f"{r_id}_{df_id}_out_{count}"
                        # Follow redirects for merged output nodes
                        resolved = uri_out_redirects.get(raw_id, raw_id)
                        seq_to_node[r_id][seq].append(resolved)
                    else:
                        seq_to_node[r_id][seq].append(f"{r_id}_{df_id}")

        for line in lineage:
            r_id, seq, in_df_id, role, g_id = line
            targets = seq_to_node.get(r_id, {}).get(seq, [])
            source = f"{r_id}_{in_df_id}"

            for target in targets:
                if source in node_ids and target in node_ids and source != target:
                    edges.append(
                        {"source": source, "target": target, "role": role, "group_id": g_id}
                    )

        # Add "stitching" edges via URIs
        # If Run A saves to URI, and Run B loads from URI later (by timestamp)
        for uri, ids in uri_to_node.items():
            # Get nodes for this URI sorted by timestamp
            uri_nodes = []
            for n_id in ids:
                node = next((n for n in nodes if n["id"] == n_id), None)
                if node:
                    uri_nodes.append(node)

            uri_nodes.sort(key=lambda x: x["timestamp"])

            # Connect consecutive steps using the same URI
            for i in range(len(uri_nodes) - 1):
                src, tgt = uri_nodes[i], uri_nodes[i + 1]
                # Only connect output kind to input kind for logical flow
                if src["kind"] in ("save", "return") and tgt["kind"] in ("source", "input"):
                    edges.append(
                        {
                            "source": src["id"],
                            "target": tgt["id"],
                            "role": "resource_flow",
                            "label": f"via {uri.split('/')[-1]}",
                        }
                    )

        # Deduplicate edges
        seen_edges: set = set()
        deduped_edges: List[Dict[str, Any]] = []
        for e in edges:
            key = (e["source"], e["target"], e.get("role", ""))
            if key not in seen_edges:
                seen_edges.add(key)
                deduped_edges.append(e)
        edges = deduped_edges

        return {
            "nodes": nodes,
            "edges": edges,
            "runs": [
                {
                    "id": r[0],
                    "function": r[1],
                    "module": r[2],
                    "status": r[3],
                    "started": r[4],
                    "ended": r[5],
                }
                for r in runs
            ],
        }
    finally:
        con.close()


def generate_html(data: Dict[str, Any], output_path: Path) -> None:
    """Generate the HTML visualization page."""

    html_content = """<!DOCTYPE html>
<html lang="en">
<head>
    <meta charset="UTF-8">
    <meta name="viewport" content="width=device-width, initial-scale=1.0">
    <title>Traceloom - Data Lineage Visualization</title>
    <script src="https://d3js.org/d3.v7.min.js"></script>
    <style>
        * {
            margin: 0;
            padding: 0;
            box-sizing: border-box;
        }

        body {
            font-family: -apple-system, BlinkMacSystemFont, 'Segoe UI', Roboto, sans-serif;
            background: #0f172a;
            color: #e2e8f0;
            overflow: hidden;
        }

        #header {
            position: fixed;
            top: 0;
            left: 0;
            right: 0;
            height: 60px;
            background: linear-gradient(90deg, #1e293b 0%, #0f172a 100%);
            border-bottom: 1px solid #334155;
            display: flex;
            align-items: center;
            padding: 0 20px;
            z-index: 100;
        }

        #header h1 {
            font-size: 20px;
            font-weight: 600;
            color: #60a5fa;
            margin-right: 30px;
        }

        #run-info {
            display: flex;
            gap: 20px;
            font-size: 13px;
            color: #94a3b8;
        }

        #run-info span {
            display: flex;
            align-items: center;
            gap: 6px;
        }

        .status-badge {
            padding: 2px 8px;
            border-radius: 4px;
            font-size: 11px;
            font-weight: 600;
            text-transform: uppercase;
        }

        .status-ok { background: #22c55e; color: #052e16; }
        .status-error { background: #ef4444; color: #450a0a; }

        #sidebar {
            position: fixed;
            top: 60px;
            left: 0;
            width: 300px;
            bottom: 0;
            background: #1e293b;
            border-right: 1px solid #334155;
            padding: 20px;
            overflow-y: auto;
            z-index: 90;
        }

        #sidebar h2 {
            font-size: 14px;
            font-weight: 600;
            color: #94a3b8;
            text-transform: uppercase;
            margin-bottom: 15px;
            letter-spacing: 0.5px;
        }

        .legend-item {
            display: flex;
            align-items: center;
            gap: 10px;
            margin-bottom: 10px;
            font-size: 13px;
        }

        .legend-color {
            width: 16px;
            height: 16px;
            border-radius: 50%;
            border: 2px solid;
        }

        #controls {
            margin-top: 30px;
            padding-top: 20px;
            border-top: 1px solid #334155;
        }

        .control-btn {
            width: 100%;
            padding: 10px;
            margin-bottom: 8px;
            background: #334155;
            border: none;
            border-radius: 6px;
            color: #e2e8f0;
            font-size: 13px;
            cursor: pointer;
            transition: background 0.2s;
        }

        .control-btn:hover {
            background: #475569;
        }

        #details-panel {
            margin-top: 20px;
            padding: 15px;
            background: #0f172a;
            border-radius: 8px;
            font-size: 12px;
        }

        #details-panel h3 {
            font-size: 13px;
            color: #60a5fa;
            margin-bottom: 10px;
        }

        #details-content {
            color: #cbd5e1;
            line-height: 1.6;
        }

        #details-content .label {
            color: #64748b;
        }

        .sample-table-container {
            margin-top: 15px;
            overflow-x: auto;
            border-top: 1px solid #334155;
            padding-top: 10px;
        }

        .sample-table {
            width: 100%;
            border-collapse: collapse;
            font-size: 10px;
        }

        .sample-table th {
            text-align: left;
            color: #94a3b8;
            border-bottom: 1px solid #334155;
            padding: 4px;
        }

        .sample-table td {
            padding: 4px;
            border-bottom: 1px solid #1e293b;
            white-space: nowrap;
            max-width: 100px;
            overflow: hidden;
            text-overflow: ellipsis;
        }

        #graph-container {
            position: fixed;
            top: 60px;
            left: 300px;
            right: 0;
            bottom: 0;
            background: #0f172a;
        }

        svg {
            width: 100%;
            height: 100%;
            background-color: #0f172a;
        }


        .link {
            fill: none;
            stroke: #64748b;
            stroke-width: 2px;
            stroke-opacity: 0.8;
        }

        .link.highlighted {
            stroke: #38bdf8;
            stroke-width: 3px;
            stroke-opacity: 1;
        }

        .node {
            cursor: grab;
        }

        .node:active {
            cursor: grabbing;
        }

        .node circle {
            stroke-width: 2px;
            transition: filter 0.2s;
        }

        .node-source circle {
            fill: #22c55e;
            stroke: #16a34a;
        }

        .node-transform circle {
            fill: #3b82f6;
            stroke: #2563eb;
        }

        .node-intermediate circle {
            fill: #8b5cf6;
            stroke: #7c3aed;
        }

        .node-output circle {
            fill: #f59e0b;
            stroke: #d97706;
        }

        .node:hover circle {
            stroke: #fff;
            stroke-width: 3px;
            filter: drop-shadow(0 0 8px rgba(255,255,255,0.5));
        }

        .node text {
            font-size: 11px;
            font-weight: 600;
            fill: #f1f5f9;
            pointer-events: none;
        }

        .edge-label {
            pointer-events: none;
            font-size: 10px;
            fill: #94a3b8;
        }

        #stats {
            position: fixed;
            bottom: 20px;
            right: 20px;
            background: rgba(30, 41, 59, 0.9);
            padding: 15px;
            border-radius: 8px;
            font-size: 12px;
            color: #94a3b8;
            border: 1px solid #334155;
        }

        #stats strong {
            color: #e2e8f0;
        }

        #no-data {
            position: fixed;
            top: 50%;
            left: 50%;
            transform: translate(-50%, -50%);
            text-align: center;
            color: #64748b;
        }
    </style>
</head>
<body>
    <div id="header">
        <h1>🔍 Traceloom Lineage</h1>
        <div id="run-info">
            <span id="run-function"></span>
            <span id="run-status"></span>
            <span id="run-duration"></span>
        </div>
    </div>

    <div id="sidebar">
        <h2>Legend</h2>
        <div class="legend-item">
            <div class="legend-color" style="background: #22c55e; border-color: #16a34a;"></div>
            <span>Source (Input/File)</span>
        </div>
        <div class="legend-item">
            <div class="legend-color" style="background: #3b82f6; border-color: #2563eb;"></div>
            <span>Transformation</span>
        </div>
        <div class="legend-item">
            <div class="legend-color" style="background: #8b5cf6; border-color: #7c3aed;"></div>
            <span>Intermediate</span>
        </div>
        <div class="legend-item">
            <div class="legend-color" style="background: #f59e0b; border-color: #d97706;"></div>
            <span>Output (Save/Return)</span>
        </div>

        <div id="controls">
            <h2>View</h2>
            <button class="control-btn" id="btn-project-view" onclick="filterByFile(null)" style="background: #1d4ed8;">📁 Project View</button>
            <div id="file-selector">
                <div id="file-list" style="margin-top: 10px;"></div>
            </div>

            <h2 style="margin-top: 20px;">Controls</h2>
            <button class="control-btn" onclick="resetZoom()">Reset View</button>
        </div>

        <div id="details-panel" style="display: none;">
            <h3>Node Details</h3>
            <div id="details-content"></div>
        </div>
    </div>

    <div id="graph-container">
        <svg id="graph"></svg>
        <div id="no-data" style="display: none;">
            <h2>No Data</h2>
            <p>No lineage data available to display.</p>
        </div>
    </div>

    <div id="stats">
        <div>Nodes: <strong id="stat-nodes">0</strong></div>
        <div>Edges: <strong id="stat-edges">0</strong></div>
        <div>Transforms: <strong id="stat-ops">0</strong></div>
    </div>

    <script>
        // Lineage data injected here
        const lineageData = {{DATA}};

        // Validate data
        if (!lineageData || !lineageData.nodes || lineageData.nodes.length === 0) {
            document.getElementById('no-data').style.display = 'block';
            document.getElementById('graph').style.display = 'none';
        } else {
            initVisualization();
        }

        function initVisualization() {
            // Update header info
            if (lineageData.runs && lineageData.runs.length > 0) {
                const latestRun = lineageData.runs[lineageData.runs.length - 1];
                document.getElementById('run-function').textContent = `📊 Project Lineage (${lineageData.runs.length} runs)`;
                document.getElementById('run-duration').textContent = `🕒 Last: ${new Date(latestRun.started * 1000).toLocaleString()}`;
                const statusEl = document.getElementById('run-status');
                statusEl.innerHTML = `<span class="status-badge status-ok">CONNECTED</span>`;
            }

            // Populate File List
            const fileList = document.getElementById('file-list');
            const uniqueFiles = [...new Set(lineageData.nodes
                .map(n => n.caller ? n.caller.file : null)
                .filter(Boolean))].sort();

            uniqueFiles.forEach(file => {
                const btn = document.createElement('button');
                btn.className = 'control-btn';
                const fileName = file.split('/').pop();
                btn.textContent = `📄 ${fileName}`;
                btn.title = file;
                btn.onclick = () => filterByFile(file, btn);
                fileList.appendChild(btn);
            });

            // Update stats
            function updateStats(nodes, edges) {
                document.getElementById('stat-nodes').textContent = nodes.length;
                document.getElementById('stat-edges').textContent = edges.length;
                document.getElementById('stat-ops').textContent = nodes.filter(n => n.type === 'transform').length;
            }

            // Setup SVG
            const container = document.getElementById('graph-container');
            const width = container.clientWidth;
            const height = container.clientHeight;

            const svg = d3.select('#graph')
                .attr('width', width)
                .attr('height', height);

            const defs = svg.append('defs');

            // Add arrowhead marker — attached to root SVG defs so it works with zoomed <g>
            defs.append('marker')
                .attr('id', 'arrowhead')
                .attr('viewBox', '0 -5 10 10')
                .attr('refX', 10)
                .attr('refY', 0)
                .attr('markerWidth', 6)
                .attr('markerHeight', 6)
                .attr('orient', 'auto')
                .attr('markerUnits', 'strokeWidth')
                .append('path')
                .attr('d', 'M0,-5L10,0L0,5')
                .attr('fill', '#64748b');

            const g = svg.append('g');
            const linkGroup = g.append('g');
            const edgeLabelGroup = g.append('g');
            const nodeGroup = g.append('g');

            // Add zoom behavior
            const zoom = d3.zoom()
                .scaleExtent([0.1, 4])
                .on('zoom', (event) => {
                    g.attr('transform', event.transform);
                });

            svg.call(zoom);

            function calculateLayout(nodes, edges) {
                if (nodes.length === 0) return;

                const nodeMap = new Map(nodes.map(n => [n.id, n]));
                const adj = new Map(nodes.map(n => [n.id, []]));
                const revAdj = new Map(nodes.map(n => [n.id, []]));
                const inDegree = new Map(nodes.map(n => [n.id, 0]));

                edges.forEach(e => {
                    const src = typeof e.source === 'object' ? e.source.id : e.source;
                    const tgt = typeof e.target === 'object' ? e.target.id : e.target;
                    if (adj.has(src) && adj.has(tgt)) {
                        adj.get(src).push(tgt);
                        revAdj.get(tgt).push(src);
                        inDegree.set(tgt, inDegree.get(tgt) + 1);
                    }
                });

                // Layer assignment (BFS)
                const layers = new Map();
                const queue = [];
                nodes.forEach(n => {
                    if (inDegree.get(n.id) === 0) {
                        layers.set(n.id, 0);
                        queue.push(n.id);
                    }
                });

                while (queue.length > 0) {
                    const u = queue.shift();
                    const nextLayer = layers.get(u) + 1;
                    adj.get(u).forEach(v => {
                        layers.set(v, Math.max(layers.get(v) || 0, nextLayer));
                        queue.push(v);
                    });
                }

                // Group nodes by layer
                const layerNodes = [];
                nodes.forEach(n => {
                    const l = layers.get(n.id) || 0;
                    if (!layerNodes[l]) layerNodes[l] = [];
                    layerNodes[l].push(n);
                });

                // Set coordinates
                const xSpacing = 250;
                const ySpacing = 100;
                layerNodes.forEach((nodesInLayer, layerIndex) => {
                    nodesInLayer.forEach((node, nodeIndex) => {
                        node.x = layerIndex * xSpacing + 100;
                        node.y = (nodeIndex - (nodesInLayer.length - 1) / 2) * ySpacing + height / 2;
                    });
                });
            }

            // Global filter state
            window.filterByFile = function(filePath, btn) {
                // Update UI buttons
                document.querySelectorAll('#controls .control-btn').forEach(b => b.style.background = '');
                if (btn) {
                    btn.style.background = '#1d4ed8';
                    document.getElementById('run-function').textContent = `📄 File: ${filePath.split('/').pop()}`;
                } else {
                    document.getElementById('btn-project-view').style.background = '#1d4ed8';
                    document.getElementById('run-function').textContent = `📊 Project Lineage (${lineageData.runs.length} runs)`;
                }

                let filteredNodes, filteredEdges;

                if (!filePath) {
                    // PROJECT VIEW: one canonical node per dataset URI, run-logic edges only.

                    // 1. Collect source/output nodes (no returns).
                    const ioNodes = lineageData.nodes.filter(n =>
                        (n.type === 'source' || n.type === 'output') && n.kind !== 'return' && n.uri
                    );

                    // 2. Deduplicate by URI — keep the most recent node per URI.
                    const byUri = new Map();
                    ioNodes.forEach(n => {
                        const existing = byUri.get(n.uri);
                        if (!existing || n.timestamp > existing.timestamp) {
                            byUri.set(n.uri, n);
                        }
                    });

                    // 3. Build a remapping: original node id -> canonical node id (by URI)
                    const remap = new Map();
                    ioNodes.forEach(n => {
                        remap.set(n.id, byUri.get(n.uri).id);
                    });

                    filteredNodes = [...byUri.values()];
                    const filteredNodeIds = new Set(filteredNodes.map(n => n.id));

                    // 4. Run-logic edges between deduplicated nodes.
                    filteredEdges = [];
                    const seenEdges = new Set();
                    const runIds = [...new Set(lineageData.nodes.map(n => n.run_id))];
                    runIds.forEach(r_id => {
                        const runNodes = lineageData.nodes.filter(n => n.run_id === r_id);
                        const sources = runNodes.filter(n => n.type === 'source' && n.uri);
                        const outputs = runNodes.filter(n => n.type === 'output' && n.kind !== 'return' && n.uri);
                        const runInfo = lineageData.runs.find(r => r.id === r_id);
                        const label = runInfo ? runInfo.function : 'run';

                        sources.forEach(s => {
                            outputs.forEach(o => {
                                const src = remap.get(s.id) || s.id;
                                const tgt = remap.get(o.id) || o.id;
                                if (filteredNodeIds.has(src) && filteredNodeIds.has(tgt) && src !== tgt) {
                                    const key = `${src}__${tgt}__${label}`;
                                    if (!seenEdges.has(key)) {
                                        seenEdges.add(key);
                                        filteredEdges.push({ source: src, target: tgt, role: 'run_logic', label: label });
                                    }
                                }
                            });
                        });
                    });

                    // 5. Resource-flow edges between deduplicated nodes (cross-run stitching).
                    lineageData.edges.filter(e => e.role === 'resource_flow').forEach(e => {
                        const src = remap.get(e.source) || e.source;
                        const tgt = remap.get(e.target) || e.target;
                        if (filteredNodeIds.has(src) && filteredNodeIds.has(tgt) && src !== tgt) {
                            const key = `${src}__${tgt}__resource_flow`;
                            if (!seenEdges.has(key)) {
                                seenEdges.add(key);
                                filteredEdges.push({ source: src, target: tgt, role: 'resource_flow', label: e.label });
                            }
                        }
                    });
                } else {
                    // FILE VIEW: only nodes whose caller is this file, only edges whose
                    // both endpoints belong to this file.
                    filteredNodes = lineageData.nodes.filter(n => n.caller && n.caller.file === filePath);
                    const fileNodeIds = new Set(filteredNodes.map(n => n.id));
                    filteredEdges = lineageData.edges.filter(e =>
                        fileNodeIds.has(e.source) && fileNodeIds.has(e.target)
                    );
                }

                filteredNodes = JSON.parse(JSON.stringify(filteredNodes));
                filteredEdges = JSON.parse(JSON.stringify(filteredEdges));

                calculateLayout(filteredNodes, filteredEdges);
                updateGraph(filteredNodes, filteredEdges);
            };

            function nodeRadius(d) {
                return d.type === 'source' || d.type === 'output' ? 22 : 16;
            }

            function nodeLabel(d) {
                if ((d.type === 'source' || d.type === 'output') && d.uri) {
                    return d.uri.split('/').pop();
                }
                let label = d.label || '';
                if (label.startsWith('df.')) label = label.slice(3);
                if (label.startsWith('pd.')) label = label.slice(3);
                return label.length > 18 ? label.slice(0, 16) + '...' : label;
            }

            // Draws a bezier path that stops at the node circumference, not the centre
            function edgePath(d) {
                const r_s = nodeRadius(d.source);
                const r_t = nodeRadius(d.target);
                const dx = d.target.x - d.source.x;
                const dy = d.target.y - d.source.y;
                const dist = Math.sqrt(dx * dx + dy * dy) || 1;
                // Offset start and end by the node radius
                const sx = d.source.x + (dx / dist) * r_s;
                const sy = d.source.y + (dy / dist) * r_s;
                const tx = d.target.x - (dx / dist) * r_t;
                const ty = d.target.y - (dy / dist) * r_t;
                // Cubic bezier with horizontal tangents (Sankey-style)
                const mx = (sx + tx) / 2;
                return `M${sx},${sy} C${mx},${sy} ${mx},${ty} ${tx},${ty}`;
            }

            // redrawEdges always queries the live DOM — safe to call from drag handlers
            // across multiple updateGraph calls.
            function redrawEdges() {
                linkGroup.selectAll('.link').attr('d', edgePath);
                edgeLabelGroup.selectAll('.edge-label')
                    .attr('x', d => (d.source.x + d.target.x) / 2)
                    .attr('y', d => (d.source.y + d.target.y) / 2 - 8);
            }

            function updateGraph(nodes, edges) {
                updateStats(nodes, edges);

                // Resolve source/target to node objects
                const nodeMap = new Map(nodes.map(n => [n.id, n]));
                const validEdges = edges
                    .map(e => ({
                        ...e,
                        source: nodeMap.get(typeof e.source === 'object' ? e.source.id : e.source),
                        target: nodeMap.get(typeof e.target === 'object' ? e.target.id : e.target),
                    }))
                    .filter(e => e.source && e.target);

                // --- Links ---
                const link = linkGroup.selectAll('.link')
                    .data(validEdges, d => `${d.source.id}__${d.target.id}`);
                link.exit().remove();
                link.enter().append('path')
                    .attr('class', 'link')
                    .attr('marker-end', 'url(#arrowhead)')
                    .merge(link);

                // --- Edge labels ---
                const labeledEdges = validEdges.filter(e => e.label);
                const edgeLabel = edgeLabelGroup.selectAll('.edge-label')
                    .data(labeledEdges, d => `${d.source.id}__${d.target.id}`);
                edgeLabel.exit().remove();
                edgeLabel.enter().append('text')
                    .attr('class', 'edge-label')
                    .attr('text-anchor', 'middle')
                    .merge(edgeLabel)
                    .text(d => d.label);

                // --- Nodes ---
                const node = nodeGroup.selectAll('.node')
                    .data(nodes, d => d.id);
                node.exit().remove();
                const nodeEnter = node.enter().append('g')
                    .attr('class', d => `node node-${d.type}`)
                    .call(d3.drag()
                        .on('drag', function(event, d) {
                            d.x = event.x;
                            d.y = event.y;
                            d3.select(this).attr('transform', `translate(${d.x},${d.y})`);
                            redrawEdges();
                        }));
                nodeEnter.append('circle');
                nodeEnter.append('text').attr('text-anchor', 'middle');

                const allNodes = nodeEnter.merge(node);
                allNodes.select('circle').attr('r', nodeRadius);
                allNodes.select('text')
                    .attr('dy', d => nodeRadius(d) + 14)
                    .text(nodeLabel);
                allNodes.attr('transform', d => `translate(${d.x},${d.y})`);

                allNodes.on('click', (event, d) => {
                    showNodeDetails(d);
                    linkGroup.selectAll('.link').classed('highlighted', l =>
                        l.source.id === d.id || l.target.id === d.id);
                });

                redrawEdges();

                // Fit view
                const xs = nodes.map(n => n.x);
                const ys = nodes.map(n => n.y);
                const pad = 80;
                const minX = Math.min(...xs) - pad, maxX = Math.max(...xs) + pad;
                const minY = Math.min(...ys) - pad, maxY = Math.max(...ys) + pad;
                const scale = Math.min(width / (maxX - minX), height / (maxY - minY), 1.5);
                const tx = width / 2 - ((minX + maxX) / 2) * scale;
                const ty = height / 2 - ((minY + maxY) / 2) * scale;
                svg.transition().duration(600)
                    .call(zoom.transform, d3.zoomIdentity.translate(tx, ty).scale(scale));
            }

            // Initial render
            window.filterByFile(null);

            // Show node details
            function showNodeDetails(d) {
                const panel = document.getElementById('details-panel');
                const content = document.getElementById('details-content');

                panel.style.display = 'block';

                let html = `
                    <div><span class="label">Type:</span> ${d.type}</div>
                    <div><span class="label">Operation:</span> ${d.label}</div>
                    <div><span class="label">Sequence:</span> #${d.seq}</div>
                `;

                if (d.shape) {
                    html += `<div><span class="label">Shape:</span> ${d.shape[0]} rows × ${d.shape[1]} cols</div>`;
                }

                if (d.caller && d.caller.file) {
                    const file = d.caller.file.split('/').pop();
                    html += `<div><span class="label">Source:</span> ${file}:${d.caller.line}</div>`;
                }

                if (d.origin && d.origin.type) {
                    html += `<div><span class="label">Origin:</span> ${d.origin.type}</div>`;
                }
                
                // Show operation details (Args/Kwargs)
                const details = d.details || {};
                if (details.args && details.args.length > 0) {
                    const argsStr = details.args.map(a => 
                        typeof a === 'object' ? JSON.stringify(a) : a
                    ).join(', ');
                    html += `<div><span class="label">Args:</span> ${argsStr}</div>`;
                }
                if (details.kwargs && Object.keys(details.kwargs).length > 0) {
                    const kwargsStr = Object.entries(details.kwargs)
                        .map(([k, v]) => `${k}=${typeof v === 'object' ? JSON.stringify(v) : v}`)
                        .join(', ');
                    html += `<div><span class="label">Kwargs:</span> ${kwargsStr}</div>`;
                }

                if (d.sample && d.sample.length > 0) {
                    html += `<div class="sample-table-container">`;
                    html += `<h3>Data Sample</h3>`;
                    html += `<table class="sample-table"><thead><tr>`;
                    
                    // Header
                    const columns = Object.keys(d.sample[0]);
                    columns.forEach(col => {
                        html += `<th>${col}</th>`;
                    });
                    html += `</tr></thead><tbody>`;
                    
                    // Rows
                    d.sample.forEach(row => {
                        html += `<tr>`;
                        columns.forEach(col => {
                            html += `<td>${row[col]}</td>`;
                        });
                        html += `</tr>`;
                    });
                    
                    html += `</tbody></table></div>`;
                }

                content.innerHTML = html;
            }


            // Control functions
            window.resetZoom = function() {
                if (lineageData.nodes.length > 0) {
                    const xs = lineageData.nodes.map(n => n.x).filter(v => v != null);
                    const ys = lineageData.nodes.map(n => n.y).filter(v => v != null);
                    if (xs.length > 0) {
                        const minX = Math.min(...xs), maxX = Math.max(...xs);
                        const minY = Math.min(...ys), maxY = Math.max(...ys);
                        const graphWidth = maxX - minX || 100;
                        const graphHeight = maxY - minY || 100;
                        const scale = Math.min((width - 150) / graphWidth, (height - 150) / graphHeight, 1) * 0.9;
                        const tx = width / 2 - (minX + maxX) / 2 * scale;
                        const ty = height / 2 - (minY + maxY) / 2 * scale;
                        svg.transition().duration(750).call(zoom.transform, d3.zoomIdentity.translate(tx, ty).scale(scale));
                    }
                }
            };
        }
    </script>
</body>
</html>
"""

    # Inject data
    data_json = json.dumps(data, default=str)
    html_content = html_content.replace("{{DATA}}", data_json)

    output_path.write_text(html_content, encoding="utf-8")


def serve_visualization(db_path: Path, port: int = 8765) -> None:
    """Generate and serve the visualization."""
    from http.server import HTTPServer, SimpleHTTPRequestHandler
    import tempfile
    import os

    # Export data
    data = export_lineage_data(db_path)

    # Create temp directory for visualization
    viz_dir = Path(tempfile.mkdtemp(prefix="traceloom_viz_"))
    html_path = viz_dir / "index.html"

    generate_html(data, html_path)

    # Change to viz directory
    original_dir = os.getcwd()
    os.chdir(viz_dir)

    # Start server
    server = HTTPServer(("localhost", port), SimpleHTTPRequestHandler)
    url = f"http://localhost:{port}"

    print(f"🚀 Traceloom Lineage Visualization")
    print(f"📊 Database: {db_path}")
    print(f"🌐 Opening {url}...")

    webbrowser.open(url)

    try:
        server.serve_forever()
    except KeyboardInterrupt:
        print("\n👋 Shutting down...")
    finally:
        os.chdir(original_dir)
        server.shutdown()


def _bundled_static_dir() -> Optional[Path]:
    """Return the path to the bundled static frontend if it exists."""
    static = Path(__file__).resolve().parent.parent / "static"
    if static.is_dir() and (static / "index.html").exists():
        return static
    return None


def serve_reactflow_visualization(
    db_path: Path, port: int = 8000, frontend_port: int = 5173
) -> None:
    """
    Serve the ReactFlow visualization.

    If the bundled static build is present (installed via pip/uv), it serves
    the frontend directly from the FastAPI backend on a single port.
    Otherwise, it falls back to running a Vite dev server (for local
    development from the source tree).

    Args:
        db_path: Path to the DuckDB database
        port: Port for the FastAPI backend (default: 8000)
        frontend_port: Port for the Vite dev server (default: 5173, dev only)
    """
    import socket
    import subprocess
    import threading
    import time

    if not db_path.exists():
        print(f"Database not found: {db_path}")
        print("Run a pipeline first to generate lineage data.")
        return

    from traceloom.server.api import set_db_path

    set_db_path(db_path)

    static_dir = _bundled_static_dir()
    use_bundled = static_dir is not None

    print(f"Traceloom ReactFlow Visualization")
    print(f"Database: {db_path}")
    if use_bundled:
        print(f"Serving bundled frontend on http://localhost:{port}")
    else:
        print(f"Starting backend + Vite dev server...")
    print()

    def wait_for_port(host: str, p: int, timeout: int = 30) -> bool:
        start_time = time.time()
        while time.time() - start_time < timeout:
            try:
                with socket.create_connection((host, p), timeout=1):
                    return True
            except (socket.timeout, ConnectionRefusedError, OSError):
                time.sleep(0.5)
        return False

    def start_backend():
        import uvicorn

        uvicorn.run(
            "traceloom.server.api:app",
            host="0.0.0.0",
            port=port,
            log_level="info",
        )

    backend_thread = threading.Thread(target=start_backend, daemon=True)
    backend_thread.start()

    print(f"Waiting for backend on http://localhost:{port}...")
    if wait_for_port("localhost", port, timeout=10):
        print(f"Backend API is ready.")
    else:
        print(f"Backend may not be ready, continuing anyway...")

    if use_bundled:
        # Bundled mode: everything is served by FastAPI, just open the browser.
        print()
        print(f"Open http://localhost:{port} in your browser.")
        print(f"Press Ctrl+C to stop.")
        print()

        def open_browser():
            time.sleep(1)
            webbrowser.open(f"http://localhost:{port}")

        threading.Thread(target=open_browser, daemon=True).start()

        try:
            while backend_thread.is_alive():
                backend_thread.join(timeout=0.5)
        except KeyboardInterrupt:
            print("\nShutting down...")
        return

    # Dev mode: start Vite dev server alongside the backend.
    # Look for frontend/ relative to the repo root (two dirs up from this file).
    frontend_dir = Path(__file__).resolve().parent.parent.parent.parent / "frontend"
    if not frontend_dir.exists():
        print(f"Frontend directory not found: {frontend_dir}")
        print("The bundled static build is also missing.")
        print("Reinstall the package or build the frontend with:")
        print("  cd frontend && npm install && npm run build")
        return

    print(f"Frontend: http://localhost:{frontend_port}")
    print(f"Backend:  http://localhost:{port}/api/health")
    print()
    print(f"Press Ctrl+C to stop.")
    print()

    try:
        def open_browser():
            time.sleep(4)
            webbrowser.open(f"http://localhost:{frontend_port}")

        threading.Thread(target=open_browser, daemon=True).start()

        subprocess.run(
            ["npm", "run", "dev", "--", "--port", str(frontend_port), "--host"],
            cwd=str(frontend_dir),
            check=True,
        )
    except KeyboardInterrupt:
        print("\nShutting down...")
    except subprocess.CalledProcessError as e:
        print(f"Failed to start frontend: {e}")
        print("Make sure you've run 'npm install' in the frontend directory.")


if __name__ == "__main__":
    import sys

    db_path = Path(".traceloom/lineage.db")
    if len(sys.argv) > 1:
        db_path = Path(sys.argv[1])

    if not db_path.exists():
        print(f"❌ Database not found: {db_path}")
        print("Run a pipeline first to generate lineage data.")
        sys.exit(1)

    serve_visualization(db_path)
