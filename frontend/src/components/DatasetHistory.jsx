import React, { useEffect, useState } from 'react';
import { API_BASE } from '../config';

export default function DatasetHistory({ onSelect }) {
  const [datasets, setDatasets] = useState([]);
  const [loading, setLoading] = useState(true);
  const [error, setError] = useState('');

  const loadHistory = async () => {
    setLoading(true);
    try {
      const response = await fetch(`${API_BASE}/datasets`);
      if (!response.ok) throw new Error(`History request failed (${response.status})`);
      setDatasets(await response.json());
      setError('');
    } catch (err) {
      setError(err.message || 'Unable to load task history');
    } finally {
      setLoading(false);
    }
  };

  useEffect(() => {
    loadHistory();
  }, []);

  return (
    <section className="history-section" aria-live="polite">
      <div className="history-heading">
        <h2>Task history</h2>
        <button type="button" className="download-btn" onClick={loadHistory} disabled={loading}>
          Refresh
        </button>
      </div>
      {loading && <p className="empty-state">Loading task history...</p>}
      {!loading && error && <p className="status-message error">{error}</p>}
      {!loading && !error && datasets.length === 0 && (
        <p className="empty-state">No completed datasets yet. Upload a CSV to get started.</p>
      )}
      {!loading && !error && datasets.length > 0 && (
        <div className="history-list">
          {datasets.map((dataset) => (
            <button
              type="button"
              className="history-item"
              key={dataset.task_id}
              onClick={() => onSelect(dataset.task_id)}
            >
              <strong>{dataset.filename}</strong>
              <span>{dataset.rows} rows · {dataset.columns} columns</span>
              <small>{dataset.processed_at || 'Unknown completion time'}</small>
            </button>
          ))}
        </div>
      )}
    </section>
  );
}
