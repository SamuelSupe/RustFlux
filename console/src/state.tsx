import React, { createContext, useCallback, useContext, useEffect, useMemo, useRef, useState } from 'react';
import { RustFluxClient } from './api/client';
import type { OverviewResponse } from './api/types';
import { appendTelemetryPoint, createTelemetryPoint, type TelemetryPoint } from './utils/core';

const TOKEN_KEY = 'rustflux_console_admin_token';
const BASE_KEY = 'rustflux_console_base_url';

export type RefreshIntervalMs = 0 | 2000 | 5000 | 10000;
export interface AuthSession { token: string; baseUrl: string }

interface AuthCtx {
  session: AuthSession | null;
  client: RustFluxClient | null;
  initialOverview: OverviewResponse | null;
  login: (token: string, baseUrl: string) => Promise<OverviewResponse>;
  logout: () => void;
}
const AuthContext = createContext<AuthCtx | null>(null);

const loadSession = (): AuthSession | null => {
  try {
    const token = sessionStorage.getItem(TOKEN_KEY);
    return token ? { token, baseUrl: sessionStorage.getItem(BASE_KEY) ?? '' } : null;
  } catch {
    return null;
  }
};

export function AuthProvider({ children }: { children: React.ReactNode }) {
  const [session, setSession] = useState<AuthSession | null>(loadSession);
  const [initialOverview, setInitialOverview] = useState<OverviewResponse | null>(null);

  const logout = useCallback(() => {
    try { sessionStorage.removeItem(TOKEN_KEY); sessionStorage.removeItem(BASE_KEY); } catch { /* ignore */ }
    setInitialOverview(null);
    setSession(null);
  }, []);

  const login = useCallback(async (rawToken: string, rawBaseUrl: string) => {
    const token = rawToken.trim();
    const baseUrl = rawBaseUrl.trim().replace(/\/+$/, '');
    const { data } = await new RustFluxClient({ baseUrl, token }).getOverview(undefined, true);
    try { sessionStorage.setItem(TOKEN_KEY, token); sessionStorage.setItem(BASE_KEY, baseUrl); } catch { /* ignore */ }
    setInitialOverview(data);
    setSession({ token, baseUrl });
    return data;
  }, []);

  const client = useMemo(
    () => (session ? new RustFluxClient({ ...session, onUnauthorized: logout }) : null),
    [session, logout],
  );

  const value = useMemo(() => ({ session, client, initialOverview, login, logout }), [session, client, initialOverview, login, logout]);
  return <AuthContext.Provider value={value}>{children}</AuthContext.Provider>;
}

export const useAuth = () => {
  const ctx = useContext(AuthContext);
  if (!ctx) throw new Error('useAuth must be used inside AuthProvider');
  return ctx;
};

interface OverviewCtx {
  overview: OverviewResponse | null;
  history: TelemetryPoint[];
  loading: boolean;
  error: string | null;
  lastUpdatedAt: number | null;
  intervalMs: RefreshIntervalMs;
  setIntervalMs: (ms: RefreshIntervalMs) => void;
  refresh: (bypassCache?: boolean) => Promise<void>;
}
const OverviewContext = createContext<OverviewCtx | null>(null);

export function OverviewProvider({ children }: { children: React.ReactNode }) {
  const { client, initialOverview } = useAuth();
  const [overview, setOverview] = useState<OverviewResponse | null>(initialOverview);
  const [history, setHistory] = useState<TelemetryPoint[]>(() => (initialOverview ? [createTelemetryPoint(initialOverview)] : []));
  const [loading, setLoading] = useState(!initialOverview);
  const [error, setError] = useState<string | null>(null);
  const [lastUpdatedAt, setLastUpdatedAt] = useState<number | null>(initialOverview ? Date.now() : null);
  const [intervalMs, setIntervalMs] = useState<RefreshIntervalMs>(5000);
  const abortRef = useRef<AbortController | null>(null);

  const refresh = useCallback(async (bypassCache = false) => {
    if (!client) return;
    const previous = abortRef.current;
    if (previous && !previous.signal.aborted) {
      if (!bypassCache) return;
      previous.abort();
    }
    const ctrl = new AbortController();
    abortRef.current = ctrl;
    try {
      const { data, notModified } = await client.getOverview(ctrl.signal, bypassCache);
      if (ctrl.signal.aborted) return;
      const now = Date.now();
      if (!notModified) setOverview(data);
      setHistory((prev) => appendTelemetryPoint(prev, data, now));
      setError(null);
      setLastUpdatedAt(now);
    } catch (err) {
      if (ctrl.signal.aborted) return;
      setError(err instanceof Error ? err.message : String(err));
    } finally {
      if (abortRef.current === ctrl) {
        abortRef.current = null;
        if (!ctrl.signal.aborted) setLoading(false);
      }
    }
  }, [client]);

  useEffect(() => {
    if (!client) { abortRef.current?.abort(); setOverview(null); setHistory([]); setLoading(false); return; }
    if (initialOverview) {
      const now = Date.now();
      setOverview(initialOverview);
      setHistory([createTelemetryPoint(initialOverview, now)]);
      setLastUpdatedAt(now);
      setLoading(false);
    } else {
      void refresh();
    }
    return () => abortRef.current?.abort();
  }, [client, initialOverview, refresh]);

  useEffect(() => {
    if (!client || intervalMs === 0) return;
    const id = window.setInterval(() => { if (document.visibilityState === 'visible') void refresh(false); }, intervalMs);
    return () => window.clearInterval(id);
  }, [client, intervalMs, refresh]);

  const value = useMemo(
    () => ({ overview, history, loading, error, lastUpdatedAt, intervalMs, setIntervalMs, refresh }),
    [overview, history, loading, error, lastUpdatedAt, intervalMs, refresh],
  );
  return <OverviewContext.Provider value={value}>{children}</OverviewContext.Provider>;
}

export const useOverview = () => {
  const ctx = useContext(OverviewContext);
  if (!ctx) throw new Error('useOverview must be used inside OverviewProvider');
  return ctx;
};
