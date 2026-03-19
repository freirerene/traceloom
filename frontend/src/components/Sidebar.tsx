import type { NodeData, ViewMode } from '../types';
import { NodeDetails } from './NodeDetails';
import './Sidebar.css';

interface SidebarProps {
  nodes: NodeData[];
  viewMode: ViewMode;
  selectedFile: string | null;
  selectedNode: NodeData | null;
  onViewModeChange: (mode: ViewMode, file: string | null) => void;
}

export function Sidebar({
  nodes,
  viewMode,
  selectedFile,
  selectedNode,
  onViewModeChange,
}: SidebarProps) {
  const uniqueFiles = Array.from(
    new Set(
      nodes
        .map((n) => n.caller?.file)
        .filter(Boolean)
    )
  ).sort();

  return (
    <aside className="sidebar">
      <section className="sidebar-section">
        <h2 className="sidebar-heading">Legend</h2>
        <div className="legend-list">
          <div className="legend-item">
            <span className="legend-swatch legend-source" />
            <span>Source</span>
          </div>
          <div className="legend-item">
            <span className="legend-swatch legend-transform" />
            <span>Transform</span>
          </div>
          <div className="legend-item">
            <span className="legend-swatch legend-intermediate" />
            <span>Intermediate</span>
          </div>
          <div className="legend-item">
            <span className="legend-swatch legend-output" />
            <span>Output</span>
          </div>
        </div>
      </section>

      <section className="sidebar-section">
        <h2 className="sidebar-heading">View</h2>
        <button
          className={`view-btn ${viewMode === 'project' ? 'active' : ''}`}
          onClick={() => onViewModeChange('project', null)}
        >
          Project
        </button>
        {uniqueFiles.map((file) => (
          <button
            key={file}
            className={`view-btn ${selectedFile === file ? 'active' : ''}`}
            onClick={() => onViewModeChange('file', file)}
            title={file}
          >
            {file.split('/').pop()}
          </button>
        ))}
      </section>

      {selectedNode && (
        <section className="sidebar-section">
          <NodeDetails node={selectedNode} />
        </section>
      )}
    </aside>
  );
}
