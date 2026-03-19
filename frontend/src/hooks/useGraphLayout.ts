import { useMemo } from 'react';
import type { Edge, Node } from '@xyflow/react';
import dagre from 'dagre';
import type { NodeData, EdgeData } from '../types';
import type { Theme } from './useTheme';
import type { PositionMap } from './usePositions';

const NODE_WIDTH = 260;
const NODE_HEIGHT = 100;

const EDGE_PALETTES = {
  dark: {
    default: '#3d4048',
    resource: '#4a8fe7',
    run: '#b08d6a',
    labelFill: '#e8e9eb',
    labelBg: '#1f2226',
  },
  light: {
    default: '#c4c7ce',
    resource: '#2d6fd6',
    run: '#8a7356',
    labelFill: '#1a1c20',
    labelBg: '#ffffff',
  },
} as const;

export function useGraphLayout(nodes: NodeData[], edges: EdgeData[], theme: Theme = 'dark', savedPositions?: PositionMap) {
  return useMemo(() => {
    const dagreGraph = new dagre.graphlib.Graph();
    dagreGraph.setDefaultEdgeLabel(() => ({}));
    dagreGraph.setGraph({
      rankdir: 'LR',
      nodesep: 60,
      ranksep: 240,
      edgesep: 30,
      marginx: 40,
      marginy: 40,
    });

    nodes.forEach((node) => {
      dagreGraph.setNode(node.id, { width: NODE_WIDTH, height: NODE_HEIGHT });
    });

    edges.forEach((edge) => {
      dagreGraph.setEdge(edge.source, edge.target);
    });

    dagre.layout(dagreGraph);

    const layoutedNodes: Node<NodeData>[] = nodes.map((node) => {
      const pos = dagreGraph.node(node.id);
      const saved = savedPositions?.[node.id];
      return {
        id: node.id,
        type: 'lineageNode',
        position: saved
          ? { x: saved.x, y: saved.y }
          : {
              x: pos.x - NODE_WIDTH / 2,
              y: pos.y - NODE_HEIGHT / 2,
            },
        data: node,
      };
    });

    const p = EDGE_PALETTES[theme];

    const layoutedEdges: Edge<EdgeData>[] = edges.map((edge) => {
      const isResource = edge.role === 'resource_flow';
      const isRun = edge.role === 'run_logic';

      return {
        id: `${edge.source}-${edge.target}-${edge.role}`,
        source: edge.source,
        target: edge.target,
        type: 'bezier',
        animated: isResource,
        label: edge.label,
        data: edge,
        style: {
          stroke: isResource ? p.resource : isRun ? p.run : p.default,
          strokeWidth: isResource ? 2 : 1.5,
          strokeDasharray: isResource ? '6,4' : undefined,
        },
        labelStyle: {
          fill: p.labelFill,
          fontSize: 10,
          fontWeight: 500,
        },
        labelBgStyle: {
          fill: p.labelBg,
          fillOpacity: 0.92,
        },
        markerEnd: {
          type: 'arrowclosed' as const,
          width: 18,
          height: 18,
          color: isResource ? p.resource : isRun ? p.run : p.default,
        },
      };
    });

    return { nodes: layoutedNodes, edges: layoutedEdges };
  }, [nodes, edges, theme, savedPositions]);
}
