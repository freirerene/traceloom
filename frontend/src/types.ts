export type NodeType = 'source' | 'transform' | 'intermediate' | 'output';

export interface Caller {
  file: string;
  line: number;
  func: string;
}

export interface NodeData extends Record<string, unknown> {
  id: string;
  run_id: string;
  df_id: number;
  kind: string;
  type: NodeType;
  label: string;
  seq: number;
  shape: [number, number] | null;
  timestamp: number;
  caller: Caller;
  details: {
    uri?: string;
    args?: any[];
    kwargs?: Record<string, any>;
  };
  sample: Record<string, any>[] | null;
  uri?: string;
  group: string;
}

export interface EdgeData extends Record<string, unknown> {
  source: string;
  target: string;
  role: string;
  label?: string;
  group_id?: number;
}

export interface RunInfo {
  id: string;
  function: string;
  module: string;
  status: string;
  started: number;
  ended: number;
}

export interface LineageData {
  nodes: NodeData[];
  edges: EdgeData[];
  runs: RunInfo[];
}

export type ViewMode = 'project' | 'file';
