import { useState } from 'react';
import '@xyflow/react/dist/style.css';

import { LineageGraph } from './components/LineageGraph';
import { Sidebar } from './components/Sidebar';
import { Header } from './components/Header';
import { StatsPanel } from './components/StatsPanel';
import { useLineageData } from './hooks/useLineageData';
import { ThemeContext, useThemeProvider } from './hooks/useTheme';
import type { NodeData, ViewMode } from './types';

import './App.css';

function App() {
  const themeCtx = useThemeProvider();
  const { data, loading, error } = useLineageData();
  const [viewMode, setViewMode] = useState<ViewMode>('project');
  const [selectedFile, setSelectedFile] = useState<string | null>(null);
  const [selectedNode, setSelectedNode] = useState<NodeData | null>(null);

  if (loading) {
    return (
      <ThemeContext.Provider value={themeCtx}>
        <div className="loading-container">
          <div className="loading-spinner" />
          <p>Loading lineage data…</p>
        </div>
      </ThemeContext.Provider>
    );
  }

  if (error) {
    return (
      <ThemeContext.Provider value={themeCtx}>
        <div className="error-container">
          <h2>Error Loading Data</h2>
          <p>{error}</p>
          <div className="error-help">
            <h3>Troubleshooting</h3>
            <ul>
              <li>Make sure you ran: <code>uv run traceloom viz --reactflow</code></li>
              <li>Check that the backend is running on <code>http://localhost:8000</code></li>
              <li>Verify the database exists at <code>.traceloom/lineage.db</code></li>
            </ul>
            <button onClick={() => window.location.reload()} className="retry-button">
              Retry Connection
            </button>
          </div>
        </div>
      </ThemeContext.Provider>
    );
  }

  if (!data || data.nodes.length === 0) {
    return (
      <ThemeContext.Provider value={themeCtx}>
        <div className="no-data-container">
          <h2>No Data</h2>
          <p>No lineage data available to display.</p>
        </div>
      </ThemeContext.Provider>
    );
  }

  return (
    <ThemeContext.Provider value={themeCtx}>
      <div className="app-container">
        <Header runs={data.runs} />
        <Sidebar
          nodes={data.nodes}
          viewMode={viewMode}
          selectedFile={selectedFile}
          selectedNode={selectedNode}
          onViewModeChange={(mode, file) => {
            setViewMode(mode);
            setSelectedFile(file);
            setSelectedNode(null);
          }}
        />
        <LineageGraph
          data={data}
          viewMode={viewMode}
          selectedFile={selectedFile}
          onNodeClick={setSelectedNode}
        />
        <StatsPanel
          nodes={data.nodes}
          edges={data.edges}
          viewMode={viewMode}
          selectedFile={selectedFile}
        />
      </div>
    </ThemeContext.Provider>
  );
}

export default App;
