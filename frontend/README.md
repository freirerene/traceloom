# Traceloom Frontend

ReactFlow-based visualization for Traceloom lineage data.

## Development

```bash
npm install
npm run dev       # Start dev server (Vite + HMR)
npm run build     # Build to ../src/traceloom/static/
```

The build output is bundled with the Python package so `traceloom viz --reactflow` can serve it directly.

## Stack

- React 19 + TypeScript
- @xyflow/react (ReactFlow) for the graph
- Dagre for automatic layout
- Vite for bundling
