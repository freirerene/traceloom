import type { NodeData } from '../types';
import './NodeDetails.css';

interface NodeDetailsProps {
  node: NodeData;
}

export function NodeDetails({ node }: NodeDetailsProps) {
  return (
    <div className="node-details">
      <h3>Node Details</h3>
      <div className="details-content">
        <div className="detail-row">
          <span className="label">Type:</span>
          <span>{node.type}</span>
        </div>
        <div className="detail-row">
          <span className="label">Operation:</span>
          <span>{node.label}</span>
        </div>
        <div className="detail-row">
          <span className="label">Sequence:</span>
          <span>#{node.seq}</span>
        </div>
        {node.shape && (
          <div className="detail-row">
            <span className="label">Shape:</span>
            <span>{node.shape[0]} rows × {node.shape[1]} cols</span>
          </div>
        )}
        {node.caller && (
          <div className="detail-row">
            <span className="label">Source:</span>
            <span>
              {node.caller.file.split('/').pop()}:{node.caller.line}
            </span>
          </div>
        )}
        {node.details?.args && node.details.args.length > 0 && (
          <div className="detail-row">
            <span className="label">Args:</span>
            <span>
              {node.details.args
                .map((a) => (typeof a === 'object' ? JSON.stringify(a) : String(a)))
                .join(', ')}
            </span>
          </div>
        )}
        {node.details?.kwargs && Object.keys(node.details.kwargs).length > 0 && (
          <div className="detail-row">
            <span className="label">Kwargs:</span>
            <span>
              {Object.entries(node.details.kwargs)
                .map(([k, v]) => `${k}=${typeof v === 'object' ? JSON.stringify(v) : String(v)}`)
                .join(', ')}
            </span>
          </div>
        )}
        {node.sample && node.sample.length > 0 && (
          <div className="sample-section">
            <h4>Data Sample</h4>
            <div className="sample-table-container">
              <table className="sample-table">
                <thead>
                  <tr>
                    {Object.keys(node.sample[0]).map((col) => (
                      <th key={col}>{col}</th>
                    ))}
                  </tr>
                </thead>
                <tbody>
                  {node.sample.map((row, i) => (
                    <tr key={i}>
                      {Object.values(row).map((val, j) => (
                        <td key={j}>{String(val)}</td>
                      ))}
                    </tr>
                  ))}
                </tbody>
              </table>
            </div>
          </div>
        )}
      </div>
    </div>
  );
}
