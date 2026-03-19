import { useCallback, useEffect, useMemo, useRef } from 'react';
import {
  ReactFlow,
  Background,
  MiniMap,
  useNodesState,
  useEdgesState,
} from '@xyflow/react';
import type { Node, NodeTypes, NodeMouseHandler, NodeChange } from '@xyflow/react';

import { useReactFlow } from '@xyflow/react';
import { LineageNode } from './LineageNode';
import { useTheme } from '../hooks/useTheme';
import type { LineageData, NodeData, ViewMode } from '../types';
import { useGraphLayout } from '../hooks/useGraphLayout';
import { usePositions } from '../hooks/usePositions';
import type { PositionMap } from '../hooks/usePositions';
import { filterGraphData } from '../utils/filterGraph';
import './LineageGraph.css';

interface LineageGraphProps {
  data: LineageData;
  viewMode: ViewMode;
  selectedFile: string | null;
  onNodeClick: (node: NodeData | null) => void;
}

function GraphToolbar({ onResetLayout }: { onResetLayout: () => void }) {
  const { fitView } = useReactFlow();
  const handleFitView = useCallback(() => {
    fitView({ padding: 0.1 });
  }, [fitView]);

  return (
    <div className="graph-toolbar">
      <button onClick={handleFitView} title="Fit view">Fit View</button>
      <button onClick={onResetLayout} title="Reset to auto layout">Reset Layout</button>
    </div>
  );
}

const nodeTypes: NodeTypes = {
  lineageNode: LineageNode,
};

/* Palette lookup used by the minimap and edge hook */
const MINIMAP_COLORS_DARK: Record<string, string> = {
  source: '#14b8a6',
  transform: '#4a8fe7',
  intermediate: '#b08d6a',
  output: '#e06b50',
};

const MINIMAP_COLORS_LIGHT: Record<string, string> = {
  source: '#0d9488',
  transform: '#2d6fd6',
  intermediate: '#8a7356',
  output: '#c4503a',
};

export function LineageGraph({
  data,
  viewMode,
  selectedFile,
  onNodeClick,
}: LineageGraphProps) {
  const { theme } = useTheme();
  const isDark = theme === 'dark';

  const viewKey = viewMode === 'file' && selectedFile ? `file:${selectedFile}` : 'project';
  const { savedPositions, loaded, savePositions, clearPositions } = usePositions(viewKey);

  const { nodes: filteredNodes, edges: filteredEdges } = useMemo(() => {
    return filterGraphData(data, viewMode, selectedFile);
  }, [data, viewMode, selectedFile]);

  const { nodes: layoutedNodes, edges: layoutedEdges } = useGraphLayout(
    filteredNodes,
    filteredEdges,
    theme,
    loaded ? savedPositions : undefined,
  );

  const [nodes, setNodes, onNodesChange] = useNodesState(layoutedNodes);
  const [edges, setEdges, onEdgesChange] = useEdgesState(layoutedEdges);

  useEffect(() => {
    setNodes(layoutedNodes);
    setEdges(layoutedEdges);
  }, [layoutedNodes, layoutedEdges, setNodes, setEdges]);

  // Track drag end to persist positions
  const nodesRef = useRef(nodes);
  nodesRef.current = nodes;

  const handleNodesChange = useCallback(
    (changes: NodeChange<Node<NodeData>>[]) => {
      onNodesChange(changes);

      const hasDragEnd = changes.some(
        (c) => c.type === 'position' && !('dragging' in c && c.dragging),
      );
      if (hasDragEnd) {
        // Use setTimeout to read positions after React state has updated
        setTimeout(() => {
          const posMap: PositionMap = {};
          for (const n of nodesRef.current) {
            posMap[n.id] = { x: n.position.x, y: n.position.y };
          }
          savePositions(posMap);
        }, 0);
      }
    },
    [onNodesChange, savePositions],
  );

  const handleResetLayout = useCallback(() => {
    clearPositions();
  }, [clearPositions]);

  const handleNodeClick: NodeMouseHandler = useCallback(
    (_event, node) => {
      onNodeClick(node.data as NodeData);
    },
    [onNodeClick]
  );

  const handlePaneClick = useCallback(() => {
    onNodeClick(null);
  }, [onNodeClick]);

  const colors = isDark ? MINIMAP_COLORS_DARK : MINIMAP_COLORS_LIGHT;

  // Force full remount when the view changes so stale drag positions are cleared
  const graphKey = `${viewMode}-${selectedFile ?? 'all'}`;

  return (
    <div className="lineage-graph">
      <ReactFlow
        key={graphKey}
        nodes={nodes}
        edges={edges}
        onNodesChange={handleNodesChange}
        onEdgesChange={onEdgesChange}
        onNodeClick={handleNodeClick}
        onPaneClick={handlePaneClick}
        nodeTypes={nodeTypes}
        fitView
        minZoom={0.1}
        maxZoom={4}
        defaultEdgeOptions={{
          type: 'bezier',
        }}
      >
        <Background color={isDark ? '#1a1c20' : '#e4e5e8'} gap={20} size={1} />
        <GraphToolbar onResetLayout={handleResetLayout} />
        <MiniMap
          nodeColor={(node) => {
            const d = node.data as NodeData;
            return colors[d.type] ?? (isDark ? '#3d4048' : '#c4c7ce');
          }}
          maskColor={isDark ? 'rgba(16,18,20,0.85)' : 'rgba(247,247,248,0.85)'}
          style={{ bottom: 16, right: 16 }}
          pannable
          zoomable
        />
      </ReactFlow>
    </div>
  );
}
