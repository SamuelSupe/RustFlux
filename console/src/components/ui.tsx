import { Component, createContext, useCallback, useContext, useEffect, useId, useMemo, useState, type ReactNode } from 'react';
import { AlertCircle, CheckCircle2, Info, X } from 'lucide-react';
import { useI18n } from '../i18n';

export const INPUT_CLS =
  'w-full rounded-lg border border-border-default bg-bg-inset px-3 py-2 text-sm text-text-primary placeholder:text-text-muted focus:border-ember-400 focus:outline-none focus:ring-1 focus:ring-ember-400/50 disabled:opacity-50';
export const SELECT_CLS = `${INPUT_CLS} cursor-pointer`;
export const BTN_PRIMARY =
  'inline-flex items-center justify-center gap-1.5 rounded-lg bg-ember-500 px-3.5 py-2 text-sm font-medium text-white shadow-sm transition hover:bg-ember-400 disabled:cursor-not-allowed disabled:opacity-50 cursor-pointer';
export const BTN_SECONDARY =
  'inline-flex items-center justify-center gap-1.5 rounded-lg border border-border-default bg-bg-elevated px-3 py-1.5 text-sm font-medium text-text-primary transition hover:border-border-strong hover:bg-bg-surface disabled:cursor-not-allowed disabled:opacity-50 cursor-pointer';
export const BTN_DANGER =
  'inline-flex items-center justify-center gap-1.5 rounded-lg bg-crimson-600 px-3.5 py-2 text-sm font-medium text-white transition hover:bg-crimson-500 disabled:cursor-not-allowed disabled:opacity-50 cursor-pointer';
export const BTN_GHOST =
  'inline-flex items-center justify-center gap-1.5 rounded-lg px-2.5 py-1.5 text-sm text-text-secondary transition hover:bg-bg-elevated hover:text-text-primary disabled:opacity-50 cursor-pointer';
export const CARD_CLS = 'rounded-xl border border-border-subtle bg-bg-surface shadow-sm';

export function BrandLogo({ size = 28, showWordmark = true }: { size?: number; showWordmark?: boolean }) {
  const gradId = useId();
  return (
    <div className="inline-flex items-center gap-2.5 select-none">
      <svg width={size} height={size} viewBox="0 0 36 36" fill="none" aria-hidden="true" className="shrink-0">
        <defs>
          <linearGradient id={gradId} x1="4" y1="4" x2="32" y2="32" gradientUnits="userSpaceOnUse">
            <stop offset="0%" stopColor="#ff9457" /><stop offset="100%" stopColor="#d94f15" />
          </linearGradient>
        </defs>
        <rect x="2" y="2" width="32" height="32" rx="9" fill="#181c23" stroke={`url(#${gradId})`} strokeWidth="1.75" />
        <path d="M9 13.5C13.5 13.5 14.5 9.5 19.5 9.5H27" stroke={`url(#${gradId})`} strokeWidth="2.4" strokeLinecap="round" />
        <path d="M9 18H27" stroke="#ffb68a" strokeWidth="2.4" strokeLinecap="round" />
        <path d="M9 22.5C13.5 22.5 14.5 26.5 19.5 26.5H27" stroke={`url(#${gradId})`} strokeWidth="2.4" strokeLinecap="round" />
        <circle cx="26.5" cy="9.5" r="2.2" fill="#ffb68a" /><circle cx="26.5" cy="26.5" r="2.2" fill="#ff732e" />
      </svg>
      {showWordmark && (
        <div className="flex items-center gap-1.5 text-[15px] font-semibold tracking-tight text-text-primary">
          <span>RustFlux</span>
          <span className="rounded bg-ember-500/15 px-1.5 py-0.5 font-mono text-[10px] font-medium uppercase tracking-wider text-ember-300">Console</span>
        </div>
      )}
    </div>
  );
}

const DEFAULT_STYLE = { bg: 'bg-slate-500/15 text-slate-300 border-slate-500/30', dot: 'bg-slate-400' };
const STATE_STYLES: Record<string, { bg: string; dot: string }> = {
  active: { bg: 'bg-jade-500/15 text-jade-400 border-jade-500/30', dot: 'bg-jade-400' },
  idle: DEFAULT_STYLE,
  draining: { bg: 'bg-amber-500/15 text-amber-400 border-amber-500/30', dot: 'bg-amber-400 animate-pulse' },
  suspended: { bg: 'bg-indigo-500/15 text-indigo-300 border-indigo-500/30', dot: 'bg-indigo-400' },
  waking: { bg: 'bg-cobalt-500/15 text-cobalt-300 border-cobalt-500/30', dot: 'bg-cobalt-400 animate-pulse' },
  rescaling: { bg: 'bg-ember-500/15 text-ember-300 border-ember-500/30', dot: 'bg-ember-400 animate-pulse' },
  blocked: { bg: 'bg-crimson-500/15 text-crimson-400 border-crimson-500/30', dot: 'bg-crimson-400 animate-pulse' },
  waiting_for_window: { bg: 'bg-amber-500/15 text-amber-300 border-amber-500/30', dot: 'bg-amber-400' },
};

export function StatusBadge({ state }: { state: string }) {
  const { t } = useI18n();
  const s = STATE_STYLES[state] ?? DEFAULT_STYLE;
  const label = t(`state.${state}`);
  return (
    <span className={`inline-flex items-center gap-1.5 rounded-full border px-2.5 py-0.5 text-xs font-medium ${s.bg}`}>
      <span className={`h-1.5 w-1.5 rounded-full ${s.dot}`} />
      {label === `state.${state}` ? state : label}
    </span>
  );
}

export function ProgressBar({ value, max, label, sublabel }: { value: number; max: number; label?: string; sublabel?: string }) {
  const ratio = max > 0 && Number.isFinite(value) ? Math.min(Math.max(value / max, 0), 1) : 0;
  const pct = Math.round(ratio * 100);
  const barCls = ratio >= 0.9 ? 'bg-crimson-500' : ratio >= 0.7 ? 'bg-amber-400' : 'bg-ember-400';
  return (
    <div className="space-y-1">
      {(label || sublabel) && (
        <div className="flex items-center justify-between text-xs">
          <span className="text-text-secondary">{label}</span>
          <span className="font-mono tabular-nums text-text-primary">{sublabel ?? `${pct}%`}</span>
        </div>
      )}
      <div className="h-1.5 w-full overflow-hidden rounded-full bg-bg-inset">
        <div className={`h-full rounded-full transition-all duration-300 ${barCls}`} style={{ width: `${pct}%` }} />
      </div>
    </div>
  );
}

export function Sparkline({
  values, width = 120, height = 28, color = '#ff9457', className = '',
}: { values: number[]; width?: number; height?: number; color?: string; className?: string }) {
  const gradId = useId();
  const safe = values.filter(Number.isFinite);
  if (safe.length < 2) {
    return (
      <svg width={width} height={height} viewBox={`0 0 ${width} ${height}`} className={className} aria-hidden="true">
        <line x1="2" y1={height - 4} x2={width - 2} y2={height - 4} stroke={color} strokeOpacity="0.3" strokeWidth="1.5" strokeDasharray="3 3" />
      </svg>
    );
  }
  const pad = 2, min = Math.min(...safe), max = Math.max(...safe), range = max - min;
  const pts = safe.map((v, i) => `${(pad + (i / (safe.length - 1)) * (width - pad * 2)).toFixed(1)},${(range === 0 ? height / 2 : pad + (1 - (v - min) / range) * (height - pad * 2)).toFixed(1)}`);
  return (
    <svg width={width} height={height} viewBox={`0 0 ${width} ${height}`} className={className} aria-hidden="true">
      <defs>
        <linearGradient id={gradId} x1="0" y1="0" x2="0" y2="1">
          <stop offset="0%" stopColor={color} stopOpacity="0.32" /><stop offset="100%" stopColor={color} stopOpacity="0" />
        </linearGradient>
      </defs>
      <polygon points={`${pad},${height - pad} ${pts.join(' ')} ${width - pad},${height - pad}`} fill={`url(#${gradId})`} />
      <polyline points={pts.join(' ')} fill="none" stroke={color} strokeWidth="1.75" strokeLinecap="round" strokeLinejoin="round" />
    </svg>
  );
}

export function Card({ title, icon, right, children, className = '' }: {
  title?: ReactNode; icon?: ReactNode; right?: ReactNode; children: ReactNode; className?: string;
}) {
  return (
    <section className={`${CARD_CLS} ${className}`}>
      {(title || right) && (
        <div className="flex flex-wrap items-center justify-between gap-2 border-b border-border-subtle px-5 py-3.5">
          <div className="flex items-center gap-2 text-sm font-semibold text-text-primary">{icon}<span>{title}</span></div>
          {right}
        </div>
      )}
      <div className="p-5">{children}</div>
    </section>
  );
}

export function Kv({ label, value, mono = false }: { label: ReactNode; value: ReactNode; mono?: boolean }) {
  return (
    <div className="flex items-center justify-between gap-3 py-1.5 text-sm">
      <span className="text-text-secondary">{label}</span>
      <span className={`text-right text-text-primary ${mono ? 'font-mono tabular-nums text-xs' : ''}`}>{value}</span>
    </div>
  );
}

export function Alert({ variant = 'info', children, className = '' }: {
  variant?: 'info' | 'warning' | 'danger' | 'success'; children: ReactNode; className?: string;
}) {
  const styles = {
    info: 'border-cobalt-500/30 bg-cobalt-500/10 text-cobalt-200',
    warning: 'border-amber-500/30 bg-amber-500/10 text-amber-200',
    danger: 'border-crimson-500/35 bg-crimson-500/10 text-crimson-300',
    success: 'border-jade-500/30 bg-jade-500/10 text-jade-300',
  }[variant];
  return <div role={variant === 'danger' ? 'alert' : undefined} className={`rounded-lg border px-4 py-3 text-sm ${styles} ${className}`}>{children}</div>;
}

export function Modal({ open, onClose, title, children, maxWidth = 'max-w-lg' }: {
  open: boolean; onClose: () => void; title: ReactNode; children: ReactNode; maxWidth?: string;
}) {
  useEffect(() => {
    if (!open) return;
    const onKey = (e: KeyboardEvent) => { if (e.key === 'Escape') onClose(); };
    window.addEventListener('keydown', onKey);
    return () => window.removeEventListener('keydown', onKey);
  }, [open, onClose]);
  if (!open) return null;
  return (
    <div className="fixed inset-0 z-50 flex items-center justify-center bg-black/70 p-4 backdrop-blur-xs" onMouseDown={(e) => { if (e.target === e.currentTarget) onClose(); }} role="dialog" aria-modal="true">
      <div className={`w-full ${maxWidth} max-h-[90vh] overflow-y-auto rounded-xl border border-border-default bg-bg-surface shadow-2xl`}>
        <div className="flex items-center justify-between border-b border-border-subtle px-5 py-4">
          <h3 className="text-base font-semibold text-text-primary">{title}</h3>
          <button type="button" onClick={onClose} className="rounded-lg p-1 text-text-muted hover:bg-bg-elevated hover:text-text-primary cursor-pointer" aria-label="Close"><X className="h-4 w-4" /></button>
        </div>
        <div className="p-5">{children}</div>
      </div>
    </div>
  );
}

export function ConfirmModal({ open, onClose, onConfirm, title, body, confirmLabel, destructive = false, busy = false }: {
  open: boolean; onClose: () => void; onConfirm: () => void | Promise<void>; title: string; body: ReactNode; confirmLabel?: string; destructive?: boolean; busy?: boolean;
}) {
  const { t } = useI18n();
  return (
    <Modal open={open} onClose={onClose} title={title}>
      <div className="space-y-5">
        <div className="text-sm leading-relaxed text-text-secondary">{body}</div>
        <div className="flex justify-end gap-2.5">
          <button type="button" onClick={onClose} disabled={busy} className={BTN_SECONDARY}>{t('common.cancel')}</button>
          <button type="button" onClick={() => void onConfirm()} disabled={busy} className={destructive ? BTN_DANGER : BTN_PRIMARY}>{busy ? t('common.loading') : (confirmLabel ?? t('common.confirm'))}</button>
        </div>
      </div>
    </Modal>
  );
}

export class ErrorBoundary extends Component<{ children: ReactNode }, { error: Error | null }> {
  state = { error: null as Error | null };
  static getDerivedStateFromError(error: Error) { return { error }; }
  render() {
    if (!this.state.error) return this.props.children;
    return (
      <div className="flex min-h-screen items-center justify-center bg-bg-canvas p-6 text-text-primary">
        <div className="max-w-lg space-y-4 rounded-xl border border-crimson-500/40 bg-bg-surface p-6">
          <h1 className="text-lg font-semibold text-crimson-400">Console Rendering Error</h1>
          <pre className="overflow-auto rounded-lg bg-bg-inset p-3 font-mono text-xs text-text-secondary">{this.state.error.message}</pre>
          <button type="button" onClick={() => this.setState({ error: null })} className={BTN_PRIMARY}>Retry</button>
        </div>
      </div>
    );
  }
}

type ToastType = 'success' | 'error' | 'info';
interface ToastItem { id: number; type: ToastType; message: string }
const ToastCtx = createContext<{ notify: (type: ToastType, message: string) => void } | null>(null);

export function ToastProvider({ children }: { children: ReactNode }) {
  const [items, setItems] = useState<ToastItem[]>([]);
  const notify = useCallback((type: ToastType, message: string) => {
    const id = Date.now() + Math.random();
    setItems((prev) => [...prev.slice(-4), { id, type, message }]);
    window.setTimeout(() => setItems((prev) => prev.filter((x) => x.id !== id)), 4500);
  }, []);
  const value = useMemo(() => ({ notify }), [notify]);
  return (
    <ToastCtx.Provider value={value}>
      {children}
      <div className="pointer-events-none fixed right-4 bottom-4 z-50 flex max-w-sm flex-col gap-2">
        {items.map((item) => {
          const Icon = item.type === 'success' ? CheckCircle2 : item.type === 'error' ? AlertCircle : Info;
          const cls = item.type === 'success' ? 'border-jade-500/40 text-jade-300' : item.type === 'error' ? 'border-crimson-500/45 text-crimson-300' : 'border-cobalt-500/40 text-cobalt-300';
          return (
            <div key={item.id} className={`pointer-events-auto flex items-start gap-2.5 rounded-xl border bg-bg-elevated px-4 py-3 text-sm shadow-xl ${cls}`}>
              <Icon className="mt-0.5 h-4 w-4 shrink-0" />
              <span className="flex-1 text-text-primary">{item.message}</span>
              <button type="button" onClick={() => setItems((p) => p.filter((x) => x.id !== item.id))} className="text-text-muted hover:text-text-primary cursor-pointer"><X className="h-3.5 w-3.5" /></button>
            </div>
          );
        })}
      </div>
    </ToastCtx.Provider>
  );
}

export const useToast = () => {
  const ctx = useContext(ToastCtx);
  if (!ctx) throw new Error('useToast must be used inside ToastProvider');
  return ctx;
};
