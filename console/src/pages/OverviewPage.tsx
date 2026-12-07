import { useMemo } from 'react';
import { Link } from 'react-router-dom';
import { AlertTriangle, ArrowRight, Clock, Cpu, Database, HardDrive, Layers, Plus } from 'lucide-react';
import { BTN_PRIMARY, BTN_SECONDARY, Card, Kv, ProgressBar, Sparkline, StatusBadge } from '../components/ui';
import { useI18n } from '../i18n';
import { useOverview } from '../state';
import {
  computeIngestRate, formatBytes, formatNumber, formatRate, formatTimestamp, windowBudgetUtilization,
} from '../utils/core';

export function OverviewPage() {
  const { t } = useI18n();
  const { overview, history, loading } = useOverview();

  const stats = useMemo(() => {
    const streams = overview?.streams ?? [];
    let walBytes = 0, rawLag = 0, computeLag = 0, failures = 0, quarantined = 0, openWindows = 0, waitingWm = 0, peakUtil = 0;
    for (const s of streams) {
      walBytes += s.wal_backlog_bytes;
      rawLag += s.raw_lag_bytes;
      computeLag += s.compute_lag_bytes;
      failures += s.compute_failures.length + s.delivery_failures.length + s.compute_blocked.length;
      quarantined += s.isolated_compute_count;
      openWindows += s.open_windows;
      waitingWm += s.window_usage.waiting_for_watermark;
      peakUtil = Math.max(peakUtil, windowBudgetUtilization(s.open_windows, s.window_budget.max_open_windows, s.window_usage.input_bytes, s.window_budget.max_input_bytes));
    }
    return { total: streams.length, active: streams.filter((s) => s.state === 'active').length, walBytes, rawLag, computeLag, failures, quarantined, openWindows, waitingWm, peakUtil };
  }, [overview]);

  const walTrend = useMemo(() => history.map((p) => p.walBacklogBytes), [history]);
  const windowTrend = useMemo(() => history.map((p) => p.openWindows), [history]);
  const clusterRate = useMemo(() => computeIngestRate(history), [history]);

  if (!overview && loading) return <div className="py-16 text-center text-sm text-text-muted">{t('common.loading')}</div>;
  if (!overview) return null;

  const sortedStreams = [...overview.streams].sort((a, b) => {
    const score = (s: typeof a) => (s.compute_blocked.length + s.compute_failures.length + s.delivery_failures.length) * 1e9 + s.wal_backlog_bytes;
    return score(b) - score(a);
  });

  return (
    <div className="space-y-6">
      <div className="flex flex-wrap items-center justify-between gap-3">
        <div>
          <h1 className="text-xl font-semibold tracking-tight">{t('overview.title')}</h1>
          <p className="mt-0.5 text-sm text-text-secondary">{t('overview.subtitle')}</p>
        </div>
        <Link to="/pipelines/new" className={BTN_PRIMARY}>
          <Plus className="h-4 w-4" />
          {t('overview.createPipeline')}
        </Link>
      </div>

      {/* KPI Strip */}
      <div className="grid gap-4 sm:grid-cols-2 xl:grid-cols-4">
        <Card>
          <div className="flex items-start justify-between">
            <div>
              <div className="text-xs font-medium text-text-secondary">{t('overview.totalStreams')}</div>
              <div className="mt-2 font-mono text-2xl font-semibold tabular-nums">{stats.total}</div>
            </div>
            <Layers className="h-5 w-5 text-ember-400" />
          </div>
          <div className="mt-3 flex items-center justify-between text-xs text-text-muted">
            <span>{t('state.active')}: <strong className="font-mono text-jade-400">{stats.active}</strong></span>
            <span className="font-mono text-ember-300">{formatRate(clusterRate)}</span>
          </div>
        </Card>

        <Card>
          <div className="flex items-start justify-between gap-2">
            <div>
              <div className="text-xs font-medium text-text-secondary">{t('overview.walBacklog')}</div>
              <div className="mt-2 font-mono text-2xl font-semibold tabular-nums">{formatBytes(stats.walBytes)}</div>
            </div>
            <Sparkline values={walTrend} width={90} height={32} color="#ff9457" />
          </div>
          <div className="mt-3 flex items-center justify-between text-xs text-text-muted font-mono">
            <span>{t('overview.rawLag')}: {formatBytes(stats.rawLag)}</span>
            <span>{t('overview.computeLag')}: {formatBytes(stats.computeLag)}</span>
          </div>
        </Card>

        <Card>
          <div className="flex items-start justify-between">
            <div>
              <div className="text-xs font-medium text-text-secondary">{t('overview.activeIssues')}</div>
              <div className={`mt-2 font-mono text-2xl font-semibold tabular-nums ${stats.failures > 0 ? 'text-crimson-400' : 'text-jade-400'}`}>
                {stats.failures + stats.quarantined}
              </div>
            </div>
            <AlertTriangle className={`h-5 w-5 ${stats.failures > 0 ? 'text-crimson-400' : 'text-jade-400'}`} />
          </div>
          <div className="mt-3 flex items-center justify-between text-xs text-text-muted">
            <span>{t('overview.failuresCount', { count: stats.failures })}</span>
            <span>{t('overview.quarantinedCount', { count: stats.quarantined })}</span>
          </div>
        </Card>

        <Card>
          <div className="flex items-start justify-between gap-2">
            <div>
              <div className="text-xs font-medium text-text-secondary">{t('overview.openWindows')}</div>
              <div className="mt-2 font-mono text-2xl font-semibold tabular-nums">{formatNumber(stats.openWindows)}</div>
            </div>
            <Sparkline values={windowTrend} width={90} height={32} color="#60a5fa" />
          </div>
          <div className="mt-3 flex items-center justify-between text-xs text-text-muted">
            <span>{t('overview.waitingWatermark', { count: stats.waitingWm })}</span>
            <span className="font-mono">{Math.round(stats.peakUtil * 100)}%</span>
          </div>
        </Card>
      </div>

      {/* Demand & Metadata */}
      <div className="grid gap-4 lg:grid-cols-2">
        <Card title={t('overview.workerDemand')} icon={<Cpu className="h-4 w-4 text-ember-400" />}>
          <div className="grid gap-4 sm:grid-cols-3">
            {[
              { label: t('overview.rawDemand'), val: overview.demand.raw, cls: 'text-cobalt-300' },
              { label: t('overview.computeDemand'), val: overview.demand.compute, cls: 'text-ember-300' },
              { label: t('overview.warmPool'), val: `${overview.demand.warm_slots} / ${overview.demand.warm_target}`, cls: 'text-jade-400' },
            ].map((item) => (
              <div key={item.label} className="rounded-lg border border-border-subtle bg-bg-inset p-3.5">
                <div className="text-xs text-text-secondary">{item.label}</div>
                <div className={`mt-1.5 font-mono text-2xl font-semibold tabular-nums ${item.cls}`}>{item.val}</div>
              </div>
            ))}
          </div>
          {overview.demand.warm_target > 0 && (
            <div className="mt-4">
              <ProgressBar value={overview.demand.warm_slots} max={overview.demand.warm_target} label={t('overview.warmPool')} sublabel={`${overview.demand.warm_slots} / ${overview.demand.warm_target}`} />
            </div>
          )}
        </Card>

        <Card
          title={t('overview.metadataCard')}
          icon={<Database className="h-4 w-4 text-ember-400" />}
          right={
            overview.native && (
              <Link to="/cluster" className={BTN_SECONDARY}>
                {t('overview.manageCluster')}
                <ArrowRight className="h-3.5 w-3.5" />
              </Link>
            )
          }
        >
          <div className="divide-y divide-border-subtle">
            <Kv label={t('overview.backendType')} value={<span className="uppercase text-ember-300">{overview.backend}</span>} mono />
            <Kv label={t('overview.controlClock')} value={formatTimestamp(overview.clock_ms)} mono />
            <Kv
              label={t('overview.storageConfigured')}
              value={
                <span className={overview.storage_configured ? 'text-jade-400' : 'text-text-muted'}>
                  <HardDrive className="mr-1 inline h-3.5 w-3.5" />
                  {overview.storage_configured ? t('common.enabled') : t('common.disabled')}
                </span>
              }
            />
            {overview.native && (
              <>
                <Kv label={t('overview.nativeNode')} value={`#${overview.native.node_id} · ${overview.native.role}`} mono />
                <Kv
                  label={t('overview.nativeQuorum')}
                  value={
                    <span className={overview.native.healthy_voters >= overview.native.quorum_size ? 'text-jade-400' : 'text-crimson-400'}>
                      {overview.native.healthy_voters}/{overview.native.voter_count} voters (quorum {overview.native.quorum_size})
                    </span>
                  }
                  mono
                />
                <Kv label={t('overview.nativeTerm')} value={`term ${overview.native.term} / ${overview.native.peer_count} peers`} mono />
                <Kv label={t('overview.nativeApplied')} value={`${overview.native.last_applied} / ${overview.native.snapshot_index}`} mono />
                <Kv
                  label={t('overview.nativeDisk')}
                  value={`${formatBytes(overview.native.wal_disk_bytes)} / ${formatBytes(overview.native.snapshot_disk_bytes)}`}
                  mono
                />
              </>
            )}
          </div>
        </Card>
      </div>

      {/* Streams Snapshot */}
      <Card
        title={t('overview.attentionStreams')}
        icon={<Clock className="h-4 w-4 text-ember-400" />}
        right={
          <Link to="/streams" className={BTN_SECONDARY}>
            {t('overview.viewAllStreams')}
            <ArrowRight className="h-3.5 w-3.5" />
          </Link>
        }
      >
        {sortedStreams.length === 0 ? (
          <div className="py-10 text-center space-y-3">
            <div className="text-base font-medium">{t('overview.emptyTitle')}</div>
            <p className="mx-auto max-w-md text-sm text-text-secondary">{t('overview.emptyDesc')}</p>
            <Link to="/pipelines/new" className={BTN_PRIMARY}>
              <Plus className="h-4 w-4" />
              {t('overview.createPipeline')}
            </Link>
          </div>
        ) : (
          <div className="overflow-x-auto">
            <table className="w-full text-left text-sm">
              <thead>
                <tr className="border-b border-border-subtle text-xs text-text-muted">
                  <th className="pb-2.5 font-medium">{t('streams.colStream')}</th>
                  <th className="pb-2.5 font-medium">{t('streams.colState')}</th>
                  <th className="pb-2.5 font-medium">{t('streams.colTopology')}</th>
                  <th className="pb-2.5 font-medium">{t('streams.colWatermark')}</th>
                  <th className="pb-2.5 font-medium">{t('overview.walBacklog')}</th>
                  <th className="pb-2.5 font-medium">{t('streams.colHealth')}</th>
                  <th className="pb-2.5 text-right font-medium">{t('common.actions')}</th>
                </tr>
              </thead>
              <tbody className="divide-y divide-border-subtle">
                {sortedStreams.slice(0, 8).map((s) => {
                  const errs = s.compute_failures.length + s.delivery_failures.length + s.compute_blocked.length;
                  return (
                    <tr key={s.stream_id} className="hover:bg-bg-elevated/40">
                      <td className="py-3 font-mono font-medium">
                        <Link to={`/streams/${encodeURIComponent(s.stream_id)}`} className="text-ember-300 hover:underline">
                          {s.stream_id}
                        </Link>
                        <span className="ml-1.5 text-xs text-text-muted">r{s.revision}</span>
                      </td>
                      <td className="py-3"><StatusBadge state={s.state} /></td>
                      <td className="py-3 font-mono text-xs">{s.shards} / p{s.compute_parallelism}</td>
                      <td className="py-3 font-mono text-xs tabular-nums">{formatNumber(s.high_watermark)} ({s.pending_batches})</td>
                      <td className="py-3 font-mono text-xs tabular-nums">{formatBytes(s.wal_backlog_bytes)}</td>
                      <td className="py-3 text-xs">
                        {errs === 0 && s.isolated_compute_count === 0 ? (
                          <span className="text-jade-400">{t('streams.healthy')}</span>
                        ) : (
                          <span className="font-mono text-crimson-400">{errs} err / {s.isolated_compute_count} iso</span>
                        )}
                      </td>
                      <td className="py-3 text-right">
                        <Link to={`/streams/${encodeURIComponent(s.stream_id)}`} className="text-xs font-medium text-ember-300 hover:underline">
                          {t('common.inspect')}
                        </Link>
                      </td>
                    </tr>
                  );
                })}
              </tbody>
            </table>
          </div>
        )}
      </Card>
    </div>
  );
}
