import { memo } from 'react';
import { Handle, Position } from '@xyflow/react';
import type { NodeProps } from '@xyflow/react';
import type { NodeData } from '../types';
import './LineageNode.css';

const TYPE_LABELS: Record<string, string> = {
  source: 'SRC',
  transform: 'TFM',
  intermediate: 'INT',
  output: 'OUT',
};

export const LineageNode = memo((props: NodeProps) => {
  const data = props.data as NodeData;

  const getNodeLabel = () => {
    if ((data.type === 'source' || data.type === 'output') && data.uri) {
      return data.uri.split('/').pop() || data.label;
    }
    let label = data.label || '';
    if (label.startsWith('df.')) label = label.slice(3);
    if (label.startsWith('pd.')) label = label.slice(3);
    return label.length > 26 ? label.slice(0, 24) + '\u2026' : label;
  };

  return (
    <div className={`ln-node ln-${data.type}`}>
      <Handle type="target" position={Position.Left} className="ln-handle" />

      <div className="ln-tag">
        {TYPE_LABELS[data.type] ?? data.type.toUpperCase()}
      </div>

      <div className="ln-body">
        <span className="ln-label" title={data.label}>
          {getNodeLabel()}
        </span>

        {data.shape && (
          <span className="ln-shape">
            {data.shape[0].toLocaleString()}&thinsp;&times;&thinsp;{data.shape[1]}
          </span>
        )}

        {data.caller && (
          <span className="ln-file">
            {data.caller.file.split('/').pop()}:{data.caller.line}
          </span>
        )}
      </div>

      <Handle type="source" position={Position.Right} className="ln-handle" />
    </div>
  );
});

LineageNode.displayName = 'LineageNode';
