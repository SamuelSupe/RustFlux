import { useEffect, useState } from 'react';
import { NavLink, Outlet, useLocation } from 'react-router-dom';
import {
  Activity, AlertTriangle, ArchiveRestore, Globe, Layers,
  LogOut, Menu, Network, RefreshCw, ShieldAlert, X,
} from 'lucide-react';
import { useI18n } from '../i18n';
import { useAuth, useOverview, type RefreshIntervalMs } from '../state';
import { Alert, BrandLogo, BTN_GHOST, BTN_SECONDARY } from './ui';

/* Isolated 1s ticker so <Outlet /> never re-renders on wall-clock ticks. */
function UpdatedAgo({ lastUpdatedAt }: { lastUpdatedAt: number | null }) {
  const { t } = useI18n();
  const [now, setNow] = useState(() => Date.now());
  useEffect(() => {
    const id = window.setInterval(() => setNow(Date.now()), 1000);
    return () => window.clearInterval(id);
  }, []);
  if (!lastUpdatedAt) return null;
  const sec = Math.max(0, Math.floor((now - lastUpdatedAt) / 1000));
  return (
    <span className="hidden text-xs tabular-nums text-text-muted sm:inline">
      {sec <= 1 ? t('common.justNow') : t('common.updatedAgo', { sec })}
    </span>
  );
}

export function AppLayout() {
  const { t, locale, toggleLocale } = useI18n();
  const { session, logout } = useAuth();
  const { overview, loading, error, lastUpdatedAt, intervalMs, setIntervalMs, refresh } = useOverview();
  const [drawerOpen, setDrawerOpen] = useState(false);
  const { pathname } = useLocation();

  useEffect(() => { setDrawerOpen(false); }, [pathname]);

  const issueCount = overview
    ? overview.streams.reduce((sum, s) => sum + s.compute_failures.length + s.delivery_failures.length + s.compute_blocked.length + s.isolated_compute_count, 0)
    : 0;

  const nativeDegraded = Boolean(overview?.native && overview.native.healthy_voters < overview.native.quorum_size);
  const navItems = [
    { to: '/', label: t('nav.overview'), icon: Activity, end: true, badge: 0, alert: false },
    ...(overview?.backend === 'native'
      ? [{ to: '/cluster', label: t('nav.cluster'), icon: Network, end: false, badge: overview.native?.peer_count ?? 0, alert: nativeDegraded }]
      : []),
    { to: '/streams', label: t('nav.streams'), icon: Layers, end: false, badge: overview?.streams.length ?? 0, alert: false },
    { to: '/failures', label: t('nav.failures'), icon: AlertTriangle, end: false, badge: issueCount, alert: issueCount > 0 },
    { to: '/restore', label: t('nav.restore'), icon: ArchiveRestore, end: false, badge: 0, alert: false },
  ];

  const sidebarBody = (
    <div className="flex h-full flex-col justify-between p-4">
      <div className="space-y-6">
        <div className="flex items-center justify-between px-1">
          <BrandLogo />
          <button type="button" onClick={() => setDrawerOpen(false)} className="rounded-lg p-1 text-text-muted hover:text-text-primary lg:hidden cursor-pointer">
            <X className="h-5 w-5" />
          </button>
        </div>
        <nav className="space-y-1">
          {navItems.map(({ to, label, icon: Icon, end, badge, alert }) => (
            <NavLink
              key={to}
              to={to}
              end={end}
              className={({ isActive }) =>
                `flex items-center justify-between rounded-lg px-3 py-2.5 text-sm font-medium transition ${
                  isActive ? 'bg-ember-500/15 text-ember-300' : 'text-text-secondary hover:bg-bg-elevated hover:text-text-primary'
                }`
              }
            >
              <span className="flex items-center gap-2.5"><Icon className="h-4 w-4 shrink-0" />{label}</span>
              {badge > 0 && (
                <span className={`rounded-full px-2 py-0.5 font-mono text-[11px] tabular-nums ${alert ? 'bg-crimson-500/20 text-crimson-300' : 'bg-bg-elevated text-text-muted'}`}>
                  {badge}
                </span>
              )}
            </NavLink>
          ))}
        </nav>
      </div>

      <div className="space-y-3 border-t border-border-subtle pt-4">
        <div className="rounded-lg border border-border-subtle bg-bg-inset px-3 py-2.5 text-xs space-y-1">
          <div className="flex items-center justify-between text-text-muted">
            <span>{t('nav.backend')}</span>
            <span className="font-mono uppercase text-ember-300">{overview?.backend ?? '—'}</span>
          </div>
          <div className="flex items-center justify-between text-text-muted">
            <span className="inline-flex items-center gap-1.5 text-jade-400">
              <span className="h-1.5 w-1.5 rounded-full bg-jade-400" />
              {t('nav.connected')}
            </span>
            <span className="font-mono text-text-secondary">v{overview?.version ?? '—'}</span>
          </div>
          {session?.baseUrl && <div className="truncate font-mono text-[11px] text-text-muted">{session.baseUrl}</div>}
        </div>
        <button type="button" onClick={logout} className={`${BTN_GHOST} w-full justify-start text-text-secondary hover:text-crimson-300`}>
          <LogOut className="h-4 w-4" />
          {t('nav.logout')}
        </button>
      </div>
    </div>
  );

  return (
    <div className="flex min-h-screen bg-bg-canvas text-text-primary">
      <aside className="hidden w-64 shrink-0 border-r border-border-subtle bg-bg-surface lg:block">{sidebarBody}</aside>
      {drawerOpen && (
        <div className="fixed inset-0 z-40 flex lg:hidden">
          <div className="fixed inset-0 bg-black/60" onClick={() => setDrawerOpen(false)} />
          <aside className="relative z-10 w-64 bg-bg-surface shadow-2xl">{sidebarBody}</aside>
        </div>
      )}

      <div className="flex min-w-0 flex-1 flex-col">
        <header className="sticky top-0 z-20 flex h-14 items-center justify-between gap-3 border-b border-border-subtle bg-bg-surface/90 px-4 backdrop-blur-md lg:px-6">
          <div className="flex items-center gap-2">
            <button type="button" onClick={() => setDrawerOpen(true)} className="rounded-lg p-1.5 text-text-secondary hover:bg-bg-elevated lg:hidden cursor-pointer" aria-label={t('common.menu')}>
              <Menu className="h-5 w-5" />
            </button>
            <UpdatedAgo lastUpdatedAt={lastUpdatedAt} />
          </div>

          <div className="flex items-center gap-2">
            <label className="hidden items-center gap-1.5 text-xs text-text-muted sm:flex">
              <span>{t('common.autoRefresh')}</span>
              <select
                value={intervalMs}
                onChange={(e) => setIntervalMs(Number(e.target.value) as RefreshIntervalMs)}
                className="rounded-lg border border-border-default bg-bg-inset px-2 py-1 text-xs text-text-primary cursor-pointer"
              >
                <option value={0}>{t('common.off')}</option>
                <option value={2000}>2s</option>
                <option value={5000}>5s</option>
                <option value={10000}>10s</option>
              </select>
            </label>
            <button type="button" onClick={() => void refresh(true)} disabled={loading} className={BTN_SECONDARY}>
              <RefreshCw className={`h-3.5 w-3.5 ${loading ? 'animate-spin' : ''}`} />
              <span className="hidden sm:inline">{t('common.refresh')}</span>
            </button>
            <button type="button" onClick={toggleLocale} className={BTN_SECONDARY} title="Switch Language">
              <Globe className="h-3.5 w-3.5" />
              <span>{locale === 'zh' ? 'EN' : '中文'}</span>
            </button>
          </div>
        </header>

        <main className="mx-auto w-full max-w-[1440px] flex-1 space-y-5 p-4 lg:p-6">
          {overview?.restore_mode && (
            <Alert variant="warning" className="flex items-center gap-2.5">
              <ShieldAlert className="h-4 w-4 shrink-0" />
              <span>{t('nav.restoreModeBanner')}</span>
            </Alert>
          )}
          {error && <Alert variant="danger">{error}</Alert>}
          <Outlet />
        </main>
      </div>
    </div>
  );
}
