import { useCallback, useEffect, useMemo, useState } from 'react';
import { Link, useParams, useSearchParams } from 'react-router-dom';
import { ArrowLeft, Clock, Copy, Edit3, Eye, Sliders, Trash2 } from 'lucide-react';
import type { ComputeFailure, DeliveryFailure, Isolation, PipelineView, Status } from '../api/types';
import { ComputeFailureRow, DeliveryFailureRow, IsolateModal, RerouteModal, RescaleModal, WatermarkModal } from '../components/ops';
import { Alert, BTN_DANGER, BTN_PRIMARY, BTN_SECONDARY, Card, ConfirmModal, Kv, Modal, ProgressBar, Sparkline, StatusBadge, useToast } from '../components/ui';
import { useI18n } from '../i18n';
import { useAuth, useOverview } from '../state';
import {
  bytesToHex, computeIngestRate, formatArrowDataType, formatBytes, formatDurationMs,
  formatNumber, formatRate, formatSinkSummary, formatTarget, formatTimestamp,
} from '../utils/core';

type Tab = 'status' | 'config' | 'compute-failures' | 'delivery-failures' | 'quarantine';
const VALID_TABS: Tab[] = ['status', 'config', 'compute-failures', 'delivery-failures', 'quarantine'];

export function StreamDetailPage() {
  const { streamId = '' } = useParams<{ streamId: string }>();
  const [searchParams, setSearchParams] = useSearchParams();
  const initialTab = VALID_TABS.includes(searchParams.get('tab') as Tab) ? (searchParams.get('tab') as Tab) : 'status';

  const { t } = useI18n();
  const { client } = useAuth();
  const { overview, history, refresh } = useOverview();
  const { notify } = useToast();

  const [tab, setTab] = useState<Tab>(initialTab);
  const [fallbackStatus, setFallbackStatus] = useState<Status | null>(null);
  const [pipelineView, setPipelineView] = useState<PipelineView | null>(null);
  const [quarantine, setQuarantine] = useState<Isolation[]>([]);
  const [loadingExtra, setLoadingExtra] = useState(false);
  const [configJson, setConfigJson] = useState(false);
  const [rescaleOpen, setRescaleOpen] = useState(false);
  const [watermarkOpen, setWatermarkOpen] = useState(false);
  const [isolateTarget, setIsolateTarget] = useState<ComputeFailure | null>(null);
  const [rerouteTarget, setRerouteTarget] = useState<DeliveryFailure | null>(null);
  const [inspectIso, setInspectIso] = useState<Isolation | null>(null);
  const [deleteIso, setDeleteIso] = useState<Isolation | null>(null);
  const [busyAction, setBusyAction] = useState(false);

  const status = useMemo(() => overview?.streams.find((s) => s.stream_id === streamId) ?? fallbackStatus, [overview, streamId, fallbackStatus]);

  const fetchQuarantine = useCallback(async () => {
    if (!client || !streamId) return;
    setLoadingExtra(true);
    try { setQuarantine(await client.listQuarantine(streamId)); }
    catch (ex) { notify('error', ex instanceof Error ? ex.message : String(ex)); }
    finally { setLoadingExtra(false); }
  }, [client, streamId, notify]);

  useEffect(() => { if (!status && client && streamId) void client.getStreamStatus(streamId).then(setFallbackStatus).catch(() => {}); }, [status, client, streamId]);
  useEffect(() => { if (client && streamId) void client.getPipeline(streamId).then(setPipelineView).catch(() => {}); }, [client, streamId, status?.revision]);
  useEffect(() => { if (tab === 'quarantine') void fetchQuarantine(); }, [tab, fetchQuarantine]);

  const switchTab = (next: Tab) => { setTab(next); setSearchParams(next === 'status' ? {} : { tab: next }, { replace: true }); };
  const copyText = async (text: string) => {
    try { await navigator.clipboard.writeText(text); notify('success', t('common.copied')); }
    catch { notify('error', t('common.clipboardFailed')); }
  };

  const retryCompute = async (f: ComputeFailure) => {
    if (!client || !status) return;
    setBusyAction(true);
    try {
      await client.recoverComputeFailure(streamId, f.shard, f.id, { action: 'retry', revision: status.revision });
      notify('success', t('detail.retrySubmitted', { rev: status.revision }));
      void refresh(true);
    } catch (ex) { notify('error', ex instanceof Error ? ex.message : String(ex)); }
    finally { setBusyAction(false); }
  };

  const confirmDeleteQuarantine = async () => {
    if (!client || !deleteIso) return;
    setBusyAction(true);
    try {
      await client.deleteQuarantineItem(streamId, deleteIso.failure.id);
      notify('success', t('detail.deletedQuarantineSuccess', { id: deleteIso.failure.id }));
      setDeleteIso(null);
      void fetchQuarantine();
      void refresh(true);
    } catch (ex) { notify('error', ex instanceof Error ? ex.message : String(ex)); }
    finally { setBusyAction(false); }
  };

  const walHistory = useMemo(() => history.map((p) => p.streams[streamId]?.walBacklogBytes ?? 0), [history, streamId]);
  const streamRate = useMemo(() => computeIngestRate(history, streamId), [history, streamId]);
  if (!status) return <div className="py-16 text-center text-sm text-text-muted">{t('common.loading')}</div>;

  const tabs: { id: Tab; label: string; count?: number }[] = [
    { id: 'status', label: t('detail.tabStatus') },
    { id: 'config', label: t('detail.tabConfig') },
    { id: 'compute-failures', label: t('detail.tabComputeFailures'), count: status.compute_failures.length + status.compute_blocked.length },
    { id: 'delivery-failures', label: t('detail.tabDeliveryFailures'), count: status.delivery_failures.length },
    { id: 'quarantine', label: t('detail.tabQuarantine'), count: status.isolated_compute_count },
  ];
  const pipe = pipelineView?.pipeline;
  const schemaFields = (pipe?.compute?.schema as { fields?: { name: string; data_type: unknown; nullable?: boolean }[] } | undefined)?.fields ?? [];

  return (
    <div className="space-y-5">
      <div className="flex flex-wrap items-center justify-between gap-3">
        <div className="space-y-1">
          <Link to="/streams" className="inline-flex items-center gap-1 text-xs text-text-muted hover:text-text-primary"><ArrowLeft className="h-3.5 w-3.5" />{t('detail.backToStreams')}</Link>
          <div className="flex flex-wrap items-center gap-2.5">
            <h1 className="font-mono text-2xl font-semibold tracking-tight">{status.stream_id}</h1>
            <span className="rounded bg-bg-elevated px-2 py-0.5 font-mono text-xs text-text-secondary">r{status.revision}</span>
            <StatusBadge state={status.state} />
          </div>
        </div>
        <div className="flex flex-wrap items-center gap-2">
          <button type="button" onClick={() => setRescaleOpen(true)} className={BTN_SECONDARY}><Sliders className="h-3.5 w-3.5" />{t('detail.rescale')}</button>
          <button type="button" onClick={() => setWatermarkOpen(true)} className={BTN_SECONDARY}><Clock className="h-3.5 w-3.5" />{t('detail.advanceWatermark')}</button>
          <Link to={`/pipelines/${encodeURIComponent(streamId)}/edit`} className={BTN_PRIMARY}><Edit3 className="h-3.5 w-3.5" />{t('detail.editPipeline')}</Link>
        </div>
      </div>

      <div className="flex flex-wrap gap-1 border-b border-border-subtle">
        {tabs.map((item) => (
          <button key={item.id} type="button" onClick={() => switchTab(item.id)} className={`inline-flex items-center gap-2 border-b-2 px-4 py-2.5 text-sm font-medium transition cursor-pointer ${tab === item.id ? 'border-ember-400 text-ember-300' : 'border-transparent text-text-secondary hover:text-text-primary'}`}>
            <span>{item.label}</span>
            {item.count !== undefined && item.count > 0 && <span className="rounded-full bg-crimson-500/20 px-1.5 py-0.5 font-mono text-[11px] text-crimson-300">{item.count}</span>}
          </button>
        ))}
      </div>

      {tab === 'status' && (
        <div className="grid gap-4 lg:grid-cols-2">
          <Card title={t('detail.ingestCard')} right={<span className="font-mono text-xs text-ember-300">{formatRate(streamRate)}</span>}>
            <div className="flex items-center justify-between gap-4 pb-3">
              <div><div className="text-xs text-text-muted">{t('detail.walBacklog')}</div><div className="font-mono text-xl font-semibold">{formatBytes(status.wal_backlog_bytes)}</div></div>
              <Sparkline values={walHistory} width={140} height={34} />
            </div>
            <div className="divide-y divide-border-subtle">
              <Kv label={t('detail.highWatermark')} value={formatNumber(status.high_watermark)} mono />
              <Kv label={t('detail.pendingBatches')} value={formatNumber(status.pending_batches)} mono />
              <Kv label={t('streams.colTopology')} value={`${status.shards} shards · rescale #${status.rescale_epoch}`} mono />
            </div>
          </Card>

          <Card title={t('detail.jobCard')}>
            <div className="divide-y divide-border-subtle">
              <Kv label={t('detail.jobPhase')} value={status.job ? <StatusBadge state={status.job.phase.state} /> : t('common.none')} />
              <Kv label={t('detail.lastWake')} value={status.job?.last_wake ? `${status.job.last_wake.source} (epoch ${status.job.last_wake.epoch}, ${formatTimestamp(status.job.last_wake.at)})` : '—'} mono />
              {status.job?.phase.state === 'idle' && <Kv label={t('detail.idleSince')} value={formatTimestamp(status.job.phase.since)} mono />}
              {status.job?.phase.state === 'suspended' && <Kv label={t('detail.suspendedEpoch')} value={status.job.phase.checkpoint_epoch} mono />}
            </div>
          </Card>

          <Card title={t('detail.rawLaneCard')}>
            <div className="space-y-3">
              <ProgressBar value={status.raw_cursor} max={Math.max(status.high_watermark, 1)} label={t('detail.cursor')} sublabel={`${formatNumber(status.raw_cursor)} / ${formatNumber(status.high_watermark)}`} />
              <div className="divide-y divide-border-subtle">
                <Kv label={t('detail.lagBytes')} value={formatBytes(status.raw_lag_bytes)} mono />
                <Kv label={t('detail.targetSlots')} value={status.raw_target_slots} mono />
              </div>
            </div>
          </Card>

          <Card title={t('detail.computeLaneCard')}>
            <div className="space-y-3">
              <ProgressBar value={status.compute_cursor} max={Math.max(status.high_watermark, 1)} label={t('detail.cursor')} sublabel={`${formatNumber(status.compute_cursor)} / ${formatNumber(status.high_watermark)}`} />
              <div className="divide-y divide-border-subtle">
                <Kv label={t('detail.lagBytes')} value={formatBytes(status.compute_lag_bytes)} mono />
                <Kv label={t('detail.effectiveParallelism')} value={`${status.compute_parallelism} / ${status.parallelism}`} mono />
                <Kv label={t('detail.maxStateBytes')} value={formatBytes(status.max_state_bytes)} mono />
                <Kv label={t('detail.targetSlots')} value={status.compute_target_slots} mono />
              </div>
            </div>
          </Card>

          <Card title={t('detail.windowCard')}>
            <div className="space-y-3">
              <ProgressBar value={status.open_windows} max={status.window_budget.max_open_windows} label={t('detail.openWindowsCount')} sublabel={`${status.open_windows} / ${status.window_budget.max_open_windows}`} />
              <ProgressBar value={status.window_usage.input_bytes} max={status.window_budget.max_input_bytes} label={t('detail.windowInputBytes')} sublabel={`${formatBytes(status.window_usage.input_bytes)} / ${formatBytes(status.window_budget.max_input_bytes)}`} />
              <div className="divide-y divide-border-subtle">
                <Kv label={t('detail.eventWatermark')} value={status.event_watermark_ms != null ? `${status.event_watermark_ms} (${formatTimestamp(status.event_watermark_ms)})` : '—'} mono />
                <Kv label={t('detail.waitingForWatermark')} value={status.window_usage.waiting_for_watermark} mono />
                <Kv label={t('detail.oldestWait')} value={formatDurationMs(status.window_usage.oldest_watermark_wait_ms)} mono />
                <Kv label={t('detail.rejectedBatches')} value={status.window_usage.rejected_batches} mono />
                <Kv label={t('detail.nextFireTs')} value={formatTimestamp(status.next_fire_ts)} mono />
              </div>
            </div>
          </Card>

          <Card title={t('detail.checkpointCard')}>
            {!status.checkpoint ? <div className="py-6 text-center text-sm text-text-muted">{t('common.noData')}</div> : (
              <div className="space-y-3">
                <div className="divide-y divide-border-subtle">
                  <Kv label={t('detail.checkpointEpoch')} value={status.checkpoint.epoch} mono />
                  <Kv label={t('detail.checkpointObject')} value={status.checkpoint.object} mono />
                  <Kv label={t('detail.checkpointCapturedAt')} value={formatTimestamp(status.checkpoint.captured_at)} mono />
                  <Kv label={t('detail.checkpointCursors')} value={`${status.checkpoint.high_watermark ?? '—'} / ${status.checkpoint.compute_cursor ?? '—'}`} mono />
                  <Kv label={t('detail.nextFireTs')} value={formatTimestamp(status.checkpoint.next_fire_ts)} mono />
                </div>
                <div className="rounded-lg bg-bg-inset p-2.5 font-mono text-[11px] break-all text-text-secondary">sha256: {bytesToHex(status.checkpoint.sha256)}</div>
                <div className="flex flex-wrap gap-2">
                  <button type="button" onClick={() => void copyText(bytesToHex(status.checkpoint!.sha256))} className={BTN_SECONDARY}><Copy className="h-3.5 w-3.5" />{t('detail.copyHex')}</button>
                  <button type="button" onClick={() => void copyText(JSON.stringify(status.checkpoint!.sha256))} className={BTN_SECONDARY}><Copy className="h-3.5 w-3.5" />{t('detail.copyByteArray')}</button>
                </div>
              </div>
            )}
          </Card>
        </div>
      )}

      {tab === 'config' && (
        <Card title={t('detail.configSummary')} right={<button type="button" onClick={() => setConfigJson((v) => !v)} className={BTN_SECONDARY}>{configJson ? t('detail.structuredView') : t('detail.rawJson')}</button>}>
          {!pipe ? <div className="py-8 text-center text-sm text-text-muted">{t('common.loading')}</div> : configJson ? (
            <pre className="overflow-auto rounded-lg bg-bg-inset p-4 font-mono text-xs text-text-secondary">{JSON.stringify(pipe, null, 2)}</pre>
          ) : (
            <div className="space-y-5">
              <div className="grid gap-4 border-b border-border-subtle pb-4 md:grid-cols-2">
                <div className="divide-y divide-border-subtle">
                  <Kv label={t('streams.colTopology')} value={`${pipe.shards} shards · p${pipe.parallelism}`} mono />
                  <Kv label="autoscale" value={pipe.autoscale ? t('common.enabled') : t('common.disabled')} />
                  <Kv label="idle_suspend_ms" value={pipe.idle_suspend_ms ? formatDurationMs(pipe.idle_suspend_ms) : t('common.disabled')} mono />
                  <Kv label="max_state_bytes" value={formatBytes(pipe.max_state_bytes ?? status.max_state_bytes)} mono />
                </div>
                <div className="divide-y divide-border-subtle">
                  <Kv label={t('detail.rawLaneCard')} value={formatSinkSummary(pipe.raw)} mono />
                  <Kv label={t('detail.computeLaneCard')} value={formatSinkSummary(pipe.compute?.sink)} mono />
                  <Kv label="window_ms" value={pipe.compute?.window_ms ? `${formatDurationMs(pipe.compute.window_ms)} (${pipe.compute.event_time ? 'event' : 'wall'}${pipe.compute.global_window ? ', global' : ''})` : t('common.none')} mono />
                </div>
              </div>
              {pipe.compute && (
                <>
                  <div>
                    <h4 className="mb-2 text-xs font-semibold uppercase tracking-wider text-text-muted">{t('detail.schemaFields')}</h4>
                    <div className="flex flex-wrap gap-2">
                      {schemaFields.map((f) => <span key={f.name} className="rounded-lg border border-border-subtle bg-bg-inset px-2.5 py-1 font-mono text-xs"><span className="text-ember-300">{f.name}</span>: {formatArrowDataType(f.data_type)}{f.nullable ? '?' : ''}</span>)}
                    </div>
                  </div>
                  {pipe.compute.stages && pipe.compute.stages.length > 0 && (
                    <div className="space-y-2">
                      <h4 className="text-xs font-semibold uppercase tracking-wider text-text-muted">{t('detail.sqlStages')}</h4>
                      {pipe.compute.stages.map((st) => <div key={st.name} className="rounded-lg border border-border-subtle bg-bg-inset p-3"><div className="mb-1 font-mono text-xs font-semibold text-ember-300">{st.name}</div><pre className="whitespace-pre-wrap font-mono text-xs text-text-secondary">{st.sql}</pre></div>)}
                    </div>
                  )}
                  {pipe.compute.incremental && (
                    <div className="grid gap-3 md:grid-cols-2">
                      <div className="rounded-lg border border-border-subtle bg-bg-inset p-3"><div className="mb-1 font-mono text-xs font-semibold text-cobalt-300">partial_sql</div><pre className="whitespace-pre-wrap font-mono text-xs text-text-secondary">{pipe.compute.incremental.partial_sql}</pre></div>
                      <div className="rounded-lg border border-border-subtle bg-bg-inset p-3"><div className="mb-1 font-mono text-xs font-semibold text-cobalt-300">merge_sql</div><pre className="whitespace-pre-wrap font-mono text-xs text-text-secondary">{pipe.compute.incremental.merge_sql}</pre></div>
                    </div>
                  )}
                  <div><h4 className="mb-1.5 text-xs font-semibold uppercase tracking-wider text-text-muted">SQL</h4><pre className="whitespace-pre-wrap rounded-lg border border-border-subtle bg-bg-inset p-3.5 font-mono text-xs text-text-primary">{pipe.compute.sql}</pre></div>
                </>
              )}
            </div>
          )}
        </Card>
      )}

      {tab === 'compute-failures' && (
        <div className="space-y-4">
          {status.compute_blocked.length > 0 && (
            <Alert variant="danger" className="space-y-2">
              <div className="flex flex-wrap items-center justify-between gap-2">
                <strong className="font-semibold">{t('detail.blockedTitle')}</strong>
                <Link to={`/pipelines/${encodeURIComponent(streamId)}/edit`} className={BTN_PRIMARY}>{t('detail.raiseStateBudget')}</Link>
              </div>
              <p className="text-xs opacity-90">{t('detail.blockedHint')}</p>
              <div className="space-y-1 font-mono text-xs">{status.compute_blocked.map((b, i) => <div key={i}>shard #{b.shard} · seq {b.seq_start} · {b.limit.phase}: {formatBytes(b.limit.observed_bytes)} &gt; {formatBytes(b.limit.limit_bytes)}</div>)}</div>
            </Alert>
          )}
          <Card title={t('detail.computeFailuresTitle')}>
            <p className="mb-3 text-xs text-text-secondary">{t('detail.computeFailuresHint')}</p>
            {status.compute_failures.length === 0 ? <div className="py-8 text-center text-sm text-text-muted">{t('common.noData')}</div> : (
              <div className="divide-y divide-border-subtle">
                {status.compute_failures.map((f) => <ComputeFailureRow key={f.id} streamId={streamId} rev={status.revision} failure={f} busy={busyAction} onRetry={() => void retryCompute(f)} onIsolate={() => setIsolateTarget(f)} />)}
              </div>
            )}
          </Card>
        </div>
      )}

      {tab === 'delivery-failures' && (
        <Card title={t('detail.deliveryFailuresTitle')}>
          <p className="mb-3 text-xs text-text-secondary">{t('detail.deliveryFailuresHint')}</p>
          {status.delivery_failures.length === 0 ? <div className="py-8 text-center text-sm text-text-muted">{t('common.noData')}</div> : (
            <div className="divide-y divide-border-subtle">
              {status.delivery_failures.map((f) => <DeliveryFailureRow key={`${f.lane}-${f.shard}-${f.id}`} streamId={streamId} failure={f} onReroute={() => setRerouteTarget(f)} />)}
            </div>
          )}
        </Card>
      )}

      {tab === 'quarantine' && (
        <Card title={t('detail.quarantineTitle')}>
          {loadingExtra ? <div className="py-8 text-center text-sm text-text-muted">{t('common.loading')}</div> : quarantine.length === 0 ? (
            <div className="py-8 text-center text-sm text-text-muted">{t('detail.quarantineEmpty')}</div>
          ) : (
            <div className="divide-y divide-border-subtle">
              {quarantine.map((iso) => (
                <div key={iso.failure.id} className="flex flex-wrap items-start justify-between gap-3 py-3.5">
                  <div className="min-w-0 flex-1 space-y-1">
                    <div className="font-mono text-xs">#{iso.failure.id} · shard #{iso.failure.shard} · {formatTarget(iso.failure.target)} · {t('detail.isolatedAt')}: {formatTimestamp(iso.isolated_at)}</div>
                    <pre className="whitespace-pre-wrap break-words rounded bg-bg-inset p-2 font-mono text-xs text-text-secondary">{iso.failure.reason}</pre>
                  </div>
                  <div className="flex shrink-0 gap-2">
                    <button type="button" onClick={() => setInspectIso(iso)} className={BTN_SECONDARY}><Eye className="h-3.5 w-3.5" />{t('detail.inspectPayload')}</button>
                    <button type="button" onClick={() => setDeleteIso(iso)} className={BTN_DANGER}><Trash2 className="h-3.5 w-3.5" />{t('detail.deleteQuarantine')}</button>
                  </div>
                </div>
              ))}
            </div>
          )}
        </Card>
      )}

      <RescaleModal open={rescaleOpen} onClose={() => setRescaleOpen(false)} streamId={streamId} shards={status.shards} currentParallelism={status.parallelism} onSuccess={() => void refresh(true)} />
      <WatermarkModal open={watermarkOpen} onClose={() => setWatermarkOpen(false)} streamId={streamId} currentWatermark={status.event_watermark_ms} onSuccess={() => void refresh(true)} />
      <IsolateModal streamId={streamId} failure={isolateTarget} onClose={() => setIsolateTarget(null)} onSuccess={() => void refresh(true)} />
      <RerouteModal open={rerouteTarget !== null} onClose={() => setRerouteTarget(null)} streamId={streamId} failure={rerouteTarget} onSuccess={() => void refresh(true)} />
      <Modal open={inspectIso !== null} onClose={() => setInspectIso(null)} title={inspectIso?.input.type === 'batch' ? t('detail.batchInfo') : t('detail.windowInfo')} maxWidth="max-w-2xl">
        {inspectIso && <pre className="overflow-auto rounded-lg bg-bg-inset p-3.5 font-mono text-xs text-text-secondary">{JSON.stringify(inspectIso.input, null, 2)}</pre>}
      </Modal>
      <ConfirmModal open={deleteIso !== null} onClose={() => setDeleteIso(null)} onConfirm={confirmDeleteQuarantine} busy={busyAction} destructive title={t('detail.confirmDeleteQuarantineTitle', { id: deleteIso?.failure.id ?? '' })} body={t('detail.confirmDeleteQuarantineBody')} confirmLabel={t('detail.deleteQuarantine')} />
    </div>
  );
}
