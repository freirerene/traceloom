import { useTheme } from '../hooks/useTheme';
import type { RunInfo } from '../types';
import './Header.css';

interface HeaderProps {
  runs: RunInfo[];
}

export function Header({ runs }: HeaderProps) {
  const { theme, toggle } = useTheme();
  const latestRun = runs.length > 0 ? runs[runs.length - 1] : null;

  return (
    <header className="header">
      <div className="header-left">
        <h1 className="header-title">traceloom</h1>
        <span className="header-divider" />
        <span className="header-subtitle">lineage</span>
      </div>
      <div className="header-center">
        <span className="header-meta">{runs.length} run{runs.length !== 1 ? 's' : ''}</span>
        {latestRun && (
          <>
            <span className="header-dot" />
            <span className="header-meta">
              {new Date(latestRun.started * 1000).toLocaleString()}
            </span>
            <span className="header-dot" />
            <span className="status-indicator">
              <span className="status-dot" />
              connected
            </span>
          </>
        )}
      </div>
      <button
        className="theme-toggle"
        onClick={toggle}
        aria-label={`Switch to ${theme === 'dark' ? 'light' : 'dark'} mode`}
        title={`Switch to ${theme === 'dark' ? 'light' : 'dark'} mode`}
      >
        {theme === 'dark' ? (
          <svg width="16" height="16" viewBox="0 0 16 16" fill="none">
            <circle cx="8" cy="8" r="3.5" stroke="currentColor" strokeWidth="1.5"/>
            <path d="M8 1v2M8 13v2M1 8h2M13 8h2M3.05 3.05l1.41 1.41M11.54 11.54l1.41 1.41M3.05 12.95l1.41-1.41M11.54 4.46l1.41-1.41" stroke="currentColor" strokeWidth="1.5" strokeLinecap="round"/>
          </svg>
        ) : (
          <svg width="16" height="16" viewBox="0 0 16 16" fill="none">
            <path d="M14 9.2A6.5 6.5 0 016.8 2 6 6 0 1014 9.2z" stroke="currentColor" strokeWidth="1.5" strokeLinecap="round" strokeLinejoin="round"/>
          </svg>
        )}
      </button>
    </header>
  );
}
