import type { LineageData, NodeData, EdgeData, ViewMode } from '../types';

export function filterGraphData(
  data: LineageData,
  viewMode: ViewMode,
  selectedFile: string | null
): { nodes: NodeData[]; edges: EdgeData[] } {
  if (viewMode === 'file' && selectedFile) {
    // FILE VIEW: only nodes whose caller is this file
    const filteredNodes = data.nodes.filter((n) => n.caller && n.caller.file === selectedFile);
    const fileNodeIds = new Set(filteredNodes.map((n) => n.id));
    const seenKeys = new Set<string>();
    const filteredEdges = data.edges.filter((e) => {
      if (!fileNodeIds.has(e.source) || !fileNodeIds.has(e.target)) return false;
      const key = `${e.source}__${e.target}__${e.role}`;
      if (seenKeys.has(key)) return false;
      seenKeys.add(key);
      return true;
    });
    return { nodes: filteredNodes, edges: filteredEdges };
  }

  // PROJECT VIEW: one canonical node per dataset URI, run-logic edges only
  
  // 1. Collect source/output nodes (no returns)
  const ioNodes = data.nodes.filter(
    (n) => (n.type === 'source' || n.type === 'output') && n.kind !== 'return' && n.uri
  );

  // 2. Deduplicate by URI — keep the most recent node per URI
  const byUri = new Map<string, NodeData>();
  ioNodes.forEach((n) => {
    const existing = byUri.get(n.uri!);
    if (!existing || n.timestamp > existing.timestamp) {
      byUri.set(n.uri!, n);
    }
  });

  // 3. Build a remapping: original node id -> canonical node id (by URI)
  const remap = new Map<string, string>();
  ioNodes.forEach((n) => {
    const canonical = byUri.get(n.uri!);
    if (canonical) {
      remap.set(n.id, canonical.id);
    }
  });

  const filteredNodes = Array.from(byUri.values());
  const filteredNodeIds = new Set(filteredNodes.map((n) => n.id));

  // 4. Run-logic edges between deduplicated nodes
  const filteredEdges: EdgeData[] = [];
  const seenEdges = new Set<string>();
  const runIds = Array.from(new Set(data.nodes.map((n) => n.run_id)));

  runIds.forEach((r_id) => {
    const runNodes = data.nodes.filter((n) => n.run_id === r_id);
    const sources = runNodes.filter((n) => n.type === 'source' && n.uri);
    const outputs = runNodes.filter((n) => n.type === 'output' && n.kind !== 'return' && n.uri);
    const runInfo = data.runs.find((r) => r.id === r_id);
    const label = runInfo ? runInfo.function : 'run';

    sources.forEach((s) => {
      outputs.forEach((o) => {
        const src = remap.get(s.id) || s.id;
        const tgt = remap.get(o.id) || o.id;
        if (filteredNodeIds.has(src) && filteredNodeIds.has(tgt) && src !== tgt) {
          const key = `${src}__${tgt}__${label}`;
          if (!seenEdges.has(key)) {
            seenEdges.add(key);
            filteredEdges.push({ source: src, target: tgt, role: 'run_logic', label });
          }
        }
      });
    });
  });

  // 5. Resource-flow edges between deduplicated nodes (cross-run stitching)
  data.edges
    .filter((e) => e.role === 'resource_flow')
    .forEach((e) => {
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

  return { nodes: filteredNodes, edges: filteredEdges };
}
