import type { NodeData, EdgeData, ViewMode } from '../types';
import './StatsPanel.css';

interface StatsPanelProps {
  nodes: NodeData[];
  edges: EdgeData[];
  viewMode: ViewMode;
  selectedFile: string | null;
}

export function StatsPanel({ nodes, edges, viewMode, selectedFile }: StatsPanelProps) {
  let filteredNodes = nodes;
  let filteredEdges = edges;

  if (viewMode === 'file' && selectedFile) {
    filteredNodes = nodes.filter((n) => n.caller?.file === selectedFile);
    const nodeIds = new Set(filteredNodes.map((n) => n.id));
    filteredEdges = edges.filter((e) => nodeIds.has(e.source) && nodeIds.has(e.target));
  }

  const transformCount = filteredNodes.filter((n) => n.type === 'transform').length;

  return (
    <div className="stats-panel">
      <span className="stat">{filteredNodes.length} nodes</span>
      <span className="stat-sep" />
      <span className="stat">{filteredEdges.length} edges</span>
      <span className="stat-sep" />
      <span className="stat">{transformCount} transforms</span>
    </div>
  );
}
