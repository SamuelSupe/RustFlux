import { useMemo, useState } from 'react';
import { Link } from 'react-router-dom';
import { Edit3, Plus, Search, Sliders } from 'lucide-react';
import type { Status } from '../api/types';
import { RescaleModal } from '../components/ops';
import { BTN_GHOST, BTN_PRIMARY, CARD_CLS, INPUT_CLS, ProgressBar, StatusBadge } from '../components/ui';
import { useI18n } from '../i18n';
import { useOverview } from '../state';
import { computeIngestRate, formatBytes, formatNumber, formatRate, windowBudgetUtilization } from '../utils/core';

type Filter = 'all' | 'active' | 'attention' | 'suspended' | 'windowed';

export function StreamsPage() {
  const { t } = useI18n();
  const { overview, history, refresh } = useOverview();
  const [query, setQuery] = useState('');
  const [filter, setFilter] = useState<Filter>('all');
  const [rescaleTarget, setRescaleTarget] = useState<Status | null>(null);

  const streams = useMemo(() => {
    const q = query.trim().toLowerCase();
    return (overview?.streams ?? []).filter((s) => {
      if (q && !s.stream_id.toLowerCase().includes(q)) return false;
      if (filter === 'active') return s.state === 'active';
      if (filter === 'attention') return s.compute_failures.length + s.delivery_failures.length + s.compute_blocked.length + s.isolated_compute_count > 0 || s.state === 'blocked';
      if (filter === 'suspended') return s.state === 'idle' || s.state === 'suspended' || s.state === 'draining';
      if (filter === 'windowed') return s.open_windows > 0;
      return true;
    });
  }, [overview, query, filter]);

  const filters: { id: Filter; label: string }[] = [
    { id: 'all', label: t('streams.filterAll') },
    { id: 'active', label: t('streams.filterActive') },
    { id: 'attention', label: t('streams.filterAttention') },
    { id: 'suspended', label: t('streams.filterSuspended') },
    { id: 'windowed', label: t('streams.filterWindowed') },
  ];

  return (
    <div className="space-y-5">
      <div className="flex flex-wrap items-center justify-between gap-3">
        <div>
          <h1 className="text-xl font-semibold tracking-tight">{t('streams.title')}</h1>
          <p className="mt-0.5 text-sm text-text-secondary">{t('streams.subtitle')}</p>
        </div>
        <Link to="/pipelines/new" className={BTN_PRIMARY}>
          <Plus className="h-4 w-4" />
          {t('overview.createPipeline')}
        </Link>
      </div>

      <div className="flex flex-wrap items-center justify-between gap-3">
        <div className="relative w-full max-w-xs">
          <Search className="pointer-events-none absolute top-2.5 left-3 h-4 w-4 text-text-muted" />
          <input value={query} onChange={(e) => setQuery(e.target.value)} placeholder={t('streams.searchPlaceholder')} className={`${INPUT_CLS} pl-9`} />
        </div>
        <div className="flex flex-wrap gap-1.5">
          {filters.map((f) => (
            <button
              key={f.id}
              type="button"
              onClick={() => setFilter(f.id)}
              className={`rounded-lg px-3 py-1.5 text-xs font-medium transition cursor-pointer ${
                filter === f.id ? 'bg-ember-500/20 text-ember-300 border border-ember-500/35' : 'border border-border-subtle bg-bg-surface text-text-secondary hover:text-text-primary'
              }`}
            >
              {f.label}
            </button>
          ))}
        </div>
      </div>

      <div className={`${CARD_CLS} overflow-x-auto`}>
        <table className="w-full text-left text-sm">
          <thead>
            <tr className="border-b border-border-subtle bg-bg-elevated/40 text-xs text-text-muted">
              <th className="px-4 py-3 font-medium">{t('streams.colStream')}</th>
              <th className="px-4 py-3 font-medium">{t('streams.colState')}</th>
              <th className="px-4 py-3 font-medium">{t('streams.colTopology')}</th>
              <th className="px-4 py-3 font-medium">{t('streams.colWatermark')}</th>
              <th className="px-4 py-3 font-medium">{t('streams.colRaw')}</th>
              <th className="px-4 py-3 font-medium">{t('streams.colCompute')}</th>
              <th className="px-4 py-3 font-medium">{t('streams.colWindows')}</th>
              <th className="px-4 py-3 font-medium">{t('streams.colHealth')}</th>
              <th className="px-4 py-3 text-right font-medium">{t('common.actions')}</th>
            </tr>
          </thead>
          <tbody className="divide-y divide-border-subtle">
            {streams.length === 0 ? (
              <tr><td colSpan={9} className="px-4 py-10 text-center text-sm text-text-muted">{t('common.noData')}</td></tr>
            ) : streams.map((s) => {
              const rate = computeIngestRate(history, s.stream_id);
              const errs = s.compute_failures.length + s.delivery_failures.length + s.compute_blocked.length;
              const winPct = Math.round(windowBudgetUtilization(s.open_windows, s.window_budget.max_open_windows, s.window_usage.input_bytes, s.window_budget.max_input_bytes) * 100);
              return (
                <tr key={s.stream_id} className="hover:bg-bg-elevated/40">
                  <td className="px-4 py-3">
                    <Link to={`/streams/${encodeURIComponent(s.stream_id)}`} className="font-mono font-medium text-ember-300 hover:underline">
                      {s.stream_id}
                    </Link>
                    <div className="font-mono text-[11px] text-text-muted">r{s.revision} · {formatRate(rate)}</div>
                  </td>
                  <td className="px-4 py-3"><StatusBadge state={s.state} /></td>
                  <td className="px-4 py-3 font-mono text-xs">
                    {s.shards} shards<div className="text-[11px] text-text-muted">p{s.compute_parallelism}/{s.parallelism}</div>
                  </td>
                  <td className="px-4 py-3 font-mono text-xs tabular-nums">
                    {formatNumber(s.high_watermark)}<div className="text-[11px] text-text-muted">{s.pending_batches} pending · {formatBytes(s.wal_backlog_bytes)}</div>
                  </td>
                  <td className="px-4 py-3 font-mono text-xs tabular-nums">
                    {formatNumber(s.raw_cursor)}<div className="text-[11px] text-text-muted">{formatBytes(s.raw_lag_bytes)}</div>
                  </td>
                  <td className="px-4 py-3 font-mono text-xs tabular-nums">
                    {formatNumber(s.compute_cursor)}<div className="text-[11px] text-text-muted">{formatBytes(s.compute_lag_bytes)}</div>
                  </td>
                  <td className="px-4 py-3 min-w-[120px]">
                    <ProgressBar value={winPct} max={100} sublabel={`${s.open_windows} (${winPct}%)`} />
                  </td>
                  <td className="px-4 py-3 text-xs">
                    {errs === 0 && s.isolated_compute_count === 0 ? (
                      <span className="text-jade-400">{t('streams.healthy')}</span>
                    ) : (
                      <div className="font-mono text-crimson-400">
                        {errs > 0 && <div>{errs} fail</div>}
                        {s.isolated_compute_count > 0 && <div className="text-amber-300">{s.isolated_compute_count} iso</div>}
                      </div>
                    )}
                  </td>
                  <td className="px-4 py-3 text-right whitespace-nowrap">
                    <div className="inline-flex items-center gap-1">
                      <button type="button" onClick={() => setRescaleTarget(s)} className={BTN_GHOST} title={t('streams.rescale')}>
                        <Sliders className="h-3.5 w-3.5" />
                      </button>
                      <Link to={`/pipelines/${encodeURIComponent(s.stream_id)}/edit`} className={BTN_GHOST} title={t('common.edit')}>
                        <Edit3 className="h-3.5 w-3.5" />
                      </Link>
                      <Link to={`/streams/${encodeURIComponent(s.stream_id)}`} className="ml-1 text-xs font-medium text-ember-300 hover:underline">
                        {t('common.inspect')}
                      </Link>
                    </div>
                  </td>
                </tr>
              );
            })}
          </tbody>
        </table>
      </div>

      {rescaleTarget && (
        <RescaleModal
          open
          onClose={() => setRescaleTarget(null)}
          streamId={rescaleTarget.stream_id}
          shards={rescaleTarget.shards}
          currentParallelism={rescaleTarget.parallelism}
          onSuccess={() => void refresh(true)}
        />
      )}
    </div>
  );
}
