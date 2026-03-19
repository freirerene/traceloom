import { useEffect, useState } from 'react';
import type { LineageData } from '../types';

const API_BASE_URL = import.meta.env.VITE_API_URL || 'http://localhost:8000';

export function useLineageData() {
  const [data, setData] = useState<LineageData | null>(null);
  const [loading, setLoading] = useState(true);
  const [error, setError] = useState<string | null>(null);

  useEffect(() => {
    const fetchData = async () => {
      try {
        const response = await fetch(`${API_BASE_URL}/api/lineage`, {
          mode: 'cors',
          credentials: 'omit',
        });
        
        if (!response.ok) {
          const errorText = await response.text().catch(() => response.statusText);
          throw new Error(`API returned ${response.status}: ${errorText}`);
        }
        
        const json = await response.json();
        setData(json);
        setError(null);
      } catch (err) {
        let errorMessage = 'Unknown error';
        
        if (err instanceof TypeError && err.message.includes('fetch')) {
          errorMessage = `Cannot connect to backend at ${API_BASE_URL}. Make sure the backend server is running.`;
        } else if (err instanceof Error) {
          errorMessage = err.message;
        }
        
        console.error('Failed to fetch lineage data:', err);
        setError(errorMessage);
        setData(null);
      } finally {
        setLoading(false);
      }
    };

    // Add a small delay to let backend start
    const timer = setTimeout(fetchData, 500);
    return () => clearTimeout(timer);
  }, []);

  return { data, loading, error };
}
