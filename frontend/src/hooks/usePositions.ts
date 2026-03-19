import { useCallback, useEffect, useRef, useState } from 'react';

export type PositionMap = Record<string, { x: number; y: number }>;

const DEBOUNCE_MS = 500;

export function usePositions(viewKey: string) {
  const [savedPositions, setSavedPositions] = useState<PositionMap>({});
  const [loaded, setLoaded] = useState(false);
  const timerRef = useRef<ReturnType<typeof setTimeout> | null>(null);

  // Fetch positions on mount / viewKey change
  useEffect(() => {
    setLoaded(false);
    fetch(`/api/positions?view_key=${encodeURIComponent(viewKey)}`)
      .then((r) => r.json())
      .then((data: PositionMap) => {
        setSavedPositions(data);
        setLoaded(true);
      })
      .catch(() => {
        setSavedPositions({});
        setLoaded(true);
      });
  }, [viewKey]);

  const savePositions = useCallback(
    (positions: PositionMap) => {
      if (timerRef.current) clearTimeout(timerRef.current);
      timerRef.current = setTimeout(() => {
        fetch(`/api/positions?view_key=${encodeURIComponent(viewKey)}`, {
          method: 'PUT',
          headers: { 'Content-Type': 'application/json' },
          body: JSON.stringify(positions),
        }).catch(() => {});
      }, DEBOUNCE_MS);
    },
    [viewKey],
  );

  const clearPositions = useCallback(() => {
    if (timerRef.current) clearTimeout(timerRef.current);
    setSavedPositions({});
    return fetch(`/api/positions?view_key=${encodeURIComponent(viewKey)}`, {
      method: 'DELETE',
    }).catch(() => {});
  }, [viewKey]);

  return { savedPositions, loaded, savePositions, clearPositions };
}
