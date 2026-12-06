import { useEffect, useState, type FormEvent, type ReactNode } from 'react';
import { Link } from 'react-router-dom';
import { ArrowUpRight, Plus, RotateCcw, Shuffle, Trash2 } from 'lucide-react';
import type { ComputeFailure, DeliveryFailure, Sink } from '../api/types';
import { useI18n } from '../i18n';
import { useAuth } from '../state';
import {
  COMMON_ARROW_TYPES, defaultSink, formatTarget, formatTimestamp,
  parseSchemaToRows, rowsToArrowSchema, type SchemaFieldRow,
} from '../utils/core';
import { Alert, BTN_DANGER, BTN_GHOST, BTN_PRIMARY, BTN_SECONDARY, ConfirmModal, INPUT_CLS, Modal, SELECT_CLS, useToast } from './ui';

export function SinkEditor({ value, onChange, allowStream = false, disabled = false }: {
  value: Sink; onChange: (sink: Sink) => void; allowStream?: boolean; disabled?: boolean;
}) {
  const { t } = useI18n();
  return (
    <div className="grid gap-3 sm:grid-cols-3">
      <div>
        <label className="mb-1 block text-xs font-medium text-text-secondary">{t('editor.sinkType')}</label>
        <select value={value.type} disabled={disabled} onChange={(e) => onChange(defaultSink(e.target.value as Sink['type']))} className={SELECT_CLS}>
          <option value="object">object (S3 / Disk)</option>
          <option value="http">http (Webhook)</option>
          <option value="inbox">inbox (Built-in)</option>
          {allowStream && <option value="stream">stream (Relay)</option>}
        </select>
      </div>
      {value.type === 'object' && (
        <div className="sm:col-span-2">
          <label className="mb-1 block text-xs font-medium text-text-secondary">{t('editor.sinkPrefix')}</label>
          <input value={value.prefix} disabled={disabled} onChange={(e) => onChange({ type: 'object', prefix: e.target.value })} className={`${INPUT_CLS} font-mono`} placeholder="raw" />
        </div>
      )}
      {value.type === 'http' && (
        <div className="sm:col-span-2">
          <label className="mb-1 block text-xs font-medium text-text-secondary">{t('editor.sinkUrl')}</label>
          <input value={value.url} disabled={disabled} onChange={(e) => onChange({ type: 'http', url: e.target.value })} className={`${INPUT_CLS} font-mono`} placeholder="https://receiver.example/ingest" />
        </div>
      )}
      {value.type === 'inbox' && (
        <div className="sm:col-span-2">
          <label className="mb-1 block text-xs font-medium text-text-secondary">{t('editor.sinkInbox')}</label>
          <input value={value.name} disabled={disabled} onChange={(e) => onChange({ type: 'inbox', name: e.target.value })} className={`${INPUT_CLS} font-mono`} placeholder="results" />
        </div>
      )}
      {value.type === 'stream' && (
        <>
          <div>
            <label className="mb-1 block text-xs font-medium text-text-secondary">{t('editor.sinkStream')}</label>
            <input value={value.stream} disabled={disabled} onChange={(e) => onChange({ ...value, stream: e.target.value })} className={`${INPUT_CLS} font-mono`} />
          </div>
          <div>
            <label className="mb-1 block text-xs font-medium text-text-secondary">{t('editor.sinkInput')}</label>
            <input value={value.input} disabled={disabled} onChange={(e) => onChange({ ...value, input: e.target.value })} className={`${INPUT_CLS} font-mono`} />
          </div>
        </>
      )}
    </div>
  );
}

export function SchemaBuilder({ schema, onChange }: { schema: Record<string, unknown>; onChange: (next: Record<string, unknown>) => void }) {
  const { t } = useI18n();
  const rows = parseSchemaToRows(schema);
  if (rows === null) {
    return (
      <textarea rows={5} value={JSON.stringify(schema, null, 2)} onChange={(e) => { try { onChange(JSON.parse(e.target.value) as Record<string, unknown>); } catch { /* wait */ } }} className={`${INPUT_CLS} font-mono text-xs`} />
    );
  }
  const update = (next: SchemaFieldRow[]) => onChange(rowsToArrowSchema(next) as unknown as Record<string, unknown>);
  return (
    <div className="space-y-2">
      {rows.map((row, idx) => (
        <div key={idx} className="grid items-center gap-2 sm:grid-cols-12">
          <input value={row.name} placeholder={t('editor.fieldName')} onChange={(e) => update(rows.map((r, i) => (i === idx ? { ...r, name: e.target.value } : r)))} className={`${INPUT_CLS} font-mono text-xs sm:col-span-4`} />
          <div className="flex items-center gap-1.5 sm:col-span-5">
            {row.isComplexType ? (
              <>
                <input value={row.dataType} onChange={(e) => update(rows.map((r, i) => (i === idx ? { ...r, dataType: e.target.value } : r)))} className={`${INPUT_CLS} font-mono text-xs`} />
                <button type="button" title={t('editor.switchPrimitive')} onClick={() => update(rows.map((r, i) => (i === idx ? { ...r, dataType: 'Utf8', isComplexType: false } : r)))} className="shrink-0 rounded border border-border-default px-2 py-1.5 text-[11px] text-text-secondary hover:text-text-primary cursor-pointer">Utf8</button>
              </>
            ) : (
              <select value={row.dataType} onChange={(e) => update(rows.map((r, i) => (i === idx ? { ...r, dataType: e.target.value } : r)))} className={`${SELECT_CLS} font-mono text-xs`}>
                {!COMMON_ARROW_TYPES.includes(row.dataType as (typeof COMMON_ARROW_TYPES)[number]) && <option value={row.dataType}>{row.dataType}</option>}
                {COMMON_ARROW_TYPES.map((dt) => <option key={dt} value={dt}>{dt}</option>)}
              </select>
            )}
          </div>
          <label className="flex items-center gap-1.5 text-xs text-text-secondary sm:col-span-2 cursor-pointer">
            <input type="checkbox" checked={row.nullable} onChange={(e) => update(rows.map((r, i) => (i === idx ? { ...r, nullable: e.target.checked } : r)))} className="accent-ember-500" />
            {t('editor.nullable')}
          </label>
          <div className="flex justify-end sm:col-span-1">
            <button type="button" onClick={() => update(rows.filter((_, i) => i !== idx))} className={`${BTN_GHOST} text-crimson-400`} aria-label={t('common.delete')}><Trash2 className="h-3.5 w-3.5" /></button>
          </div>
        </div>
      ))}
      <button type="button" onClick={() => update([...rows, { name: `col_${rows.length + 1}`, dataType: 'Utf8', isComplexType: false, nullable: true }])} className={BTN_SECONDARY}>
        <Plus className="h-3.5 w-3.5" />{t('editor.addField')}
      </button>
    </div>
  );
}

/* Shared Failure Row Renderers (used by both FailuresPage & StreamDetailPage) */

export function ComputeFailureRow({ streamId, rev, failure: f, showStreamLink, busy, onRetry, onIsolate }: {
  streamId: string; rev: number; failure: ComputeFailure; showStreamLink?: boolean; busy?: boolean;
  onRetry: () => void; onIsolate: () => void;
}) {
  const { t } = useI18n();
  return (
    <div className="flex flex-wrap items-start justify-between gap-3 py-3.5">
      <div className="min-w-0 flex-1 space-y-1">
        <div className="flex flex-wrap items-center gap-2 font-mono text-xs">
          {showStreamLink && <Link to={`/streams/${encodeURIComponent(streamId)}`} className="font-semibold text-ember-300 hover:underline">{streamId}</Link>}
          <span className="text-text-muted">#{f.id} · shard #{f.shard} · {formatTarget(f.target)} · {formatTimestamp(f.failed_at)}</span>
          <span className={`rounded-full px-2 py-0.5 text-[11px] ${f.requires_action ? 'bg-crimson-500/20 text-crimson-300' : 'bg-amber-500/20 text-amber-300'}`}>
            {f.requires_action ? t('detail.requiresAction') : t('detail.autoRetrying')}
          </span>
        </div>
        <pre className="whitespace-pre-wrap break-words rounded bg-bg-inset px-2.5 py-1.5 font-mono text-xs text-text-secondary">{f.reason}</pre>
      </div>
      <div className="flex shrink-0 flex-wrap items-center gap-2">
        {f.requires_action && (
          <>
            <button type="button" disabled={busy} onClick={onRetry} className={BTN_SECONDARY}>
              <RotateCcw className="h-3.5 w-3.5" />{t('detail.retryWithRev', { rev })}
            </button>
            <button type="button" onClick={onIsolate} className={BTN_DANGER}>{t('detail.isolateAction')}</button>
          </>
        )}
        {showStreamLink && <Link to={`/streams/${encodeURIComponent(streamId)}?tab=compute-failures`} className={BTN_SECONDARY}><ArrowUpRight className="h-3.5 w-3.5" /></Link>}
      </div>
    </div>
  );
}

export function DeliveryFailureRow({ streamId, failure: f, showStreamLink, onReroute }: {
  streamId: string; failure: DeliveryFailure; showStreamLink?: boolean; onReroute: () => void;
}) {
  const { t } = useI18n();
  return (
    <div className="flex flex-wrap items-start justify-between gap-3 py-3.5">
      <div className="min-w-0 flex-1 space-y-1">
        <div className="flex flex-wrap items-center gap-2 font-mono text-xs">
          {showStreamLink && <Link to={`/streams/${encodeURIComponent(streamId)}`} className="font-semibold text-ember-300 hover:underline">{streamId}</Link>}
          <span className="text-ember-300">{f.lane}</span>
          <span className="text-text-muted">#{f.id} · shard #{f.shard} · {formatTarget(f.target)} · {f.phase}{f.http_status ? ` (HTTP ${f.http_status})` : ''} · {formatTimestamp(f.failed_at)}</span>
        </div>
        <pre className="whitespace-pre-wrap break-words rounded bg-bg-inset px-2.5 py-1.5 font-mono text-xs text-text-secondary">{f.reason}</pre>
      </div>
      <div className="flex shrink-0 items-center gap-2">
        {f.reroutable ? (
          <button type="button" onClick={onReroute} className={BTN_SECONDARY}><Shuffle className="h-3.5 w-3.5" />{t('detail.rerouteAction')}</button>
        ) : (
          <span className="rounded-full border border-border-subtle px-2.5 py-1 text-xs text-text-muted">{t('detail.notReroutable')}</span>
        )}
        {showStreamLink && <Link to={`/streams/${encodeURIComponent(streamId)}?tab=delivery-failures`} className={BTN_SECONDARY}><ArrowUpRight className="h-3.5 w-3.5" /></Link>}
      </div>
    </div>
  );
}

/* Action Form Modal Shell */
function ActionModal({ open, onClose, title, maxWidth, submitLabel, submitCls = BTN_PRIMARY, disabled, onSubmit, children }: {
  open: boolean; onClose: () => void; title: string; maxWidth?: string; submitLabel: string; submitCls?: string;
  disabled?: boolean; onSubmit: () => Promise<void>; children: ReactNode;
}) {
  const { t } = useI18n();
  const [busy, setBusy] = useState(false);
  const [err, setErr] = useState<string | null>(null);
  useEffect(() => { if (open) setErr(null); }, [open]);
  const handle = async (e: FormEvent) => {
    e.preventDefault();
    setBusy(true);
    setErr(null);
    try { await onSubmit(); onClose(); }
    catch (ex) { setErr(ex instanceof Error ? ex.message : String(ex)); }
    finally { setBusy(false); }
  };
  return (
    <Modal open={open} onClose={onClose} title={title} maxWidth={maxWidth}>
      <form onSubmit={(e) => void handle(e)} className="space-y-4">
        {children}
        {err && <Alert variant="danger">{err}</Alert>}
        <div className="flex justify-end gap-2">
          <button type="button" onClick={onClose} className={BTN_SECONDARY}>{t('common.cancel')}</button>
          <button type="submit" disabled={busy || disabled} className={submitCls}>{busy ? t('common.loading') : submitLabel}</button>
        </div>
      </form>
    </Modal>
  );
}

export function RescaleModal({ open, onClose, streamId, shards, currentParallelism, onSuccess }: {
  open: boolean; onClose: () => void; streamId: string; shards: number; currentParallelism: number; onSuccess: () => void;
}) {
  const { t } = useI18n();
  const { client } = useAuth();
  const { notify } = useToast();
  const [p, setP] = useState(currentParallelism);
  useEffect(() => { if (open) setP(currentParallelism); }, [open, currentParallelism]);
  return (
    <ActionModal open={open} onClose={onClose} title={`${t('modal.rescaleTitle')} — ${streamId}`} submitLabel={t('common.confirm')} disabled={!client || p < 1 || p > shards} onSubmit={async () => { await client!.rescalePipeline(streamId, p); notify('success', t('modal.rescaleSuccess', { p })); onSuccess(); }}>
      <p className="text-sm text-text-secondary">{t('modal.rescaleDesc', { shards })}</p>
      <div>
        <label className="mb-1 block text-xs font-medium text-text-secondary">{t('modal.parallelism')}</label>
        <input type="number" min={1} max={shards} value={p} onChange={(e) => setP(Number(e.target.value))} className={`${INPUT_CLS} font-mono`} required />
      </div>
    </ActionModal>
  );
}

export function WatermarkModal({ open, onClose, streamId, currentWatermark, onSuccess }: {
  open: boolean; onClose: () => void; streamId: string; currentWatermark?: number | null; onSuccess: () => void;
}) {
  const { t } = useI18n();
  const { client } = useAuth();
  const { notify } = useToast();
  const [ms, setMs] = useState('');
  useEffect(() => { if (open) setMs(String(Math.max(Date.now(), (currentWatermark ?? 0) + 1))); }, [open, currentWatermark]);
  const num = Number(ms);
  return (
    <ActionModal open={open} onClose={onClose} title={`${t('modal.watermarkTitle')} — ${streamId}`} submitLabel={t('common.confirm')} disabled={!client || !Number.isSafeInteger(num) || num <= 0} onSubmit={async () => { await client!.advanceWatermark(streamId, num); notify('success', t('modal.watermarkSuccess', { ms: num })); onSuccess(); }}>
      <p className="text-sm text-text-secondary">{t('modal.watermarkDesc')}</p>
      <div className="rounded-lg bg-bg-inset px-3 py-2 text-xs text-text-secondary">
        {t('modal.currentWatermark')}: <span className="font-mono text-text-primary">{currentWatermark != null ? `${currentWatermark} (${formatTimestamp(currentWatermark)})` : t('common.none')}</span>
      </div>
      <div>
        <div className="mb-1 flex items-center justify-between">
          <label className="text-xs font-medium text-text-secondary">{t('modal.newWatermark')}</label>
          <button type="button" onClick={() => setMs(String(Date.now()))} className="text-xs text-ember-300 hover:underline cursor-pointer">{t('modal.useNow')}</button>
        </div>
        <input type="number" value={ms} onChange={(e) => setMs(e.target.value)} className={`${INPUT_CLS} font-mono`} required />
      </div>
    </ActionModal>
  );
}

export function RerouteModal({ open, onClose, streamId, failure, onSuccess }: {
  open: boolean; onClose: () => void; streamId: string; failure: DeliveryFailure | null; onSuccess: () => void;
}) {
  const { t } = useI18n();
  const { client } = useAuth();
  const { notify } = useToast();
  const [seqStart, setSeqStart] = useState(1);
  const [seqEnd, setSeqEnd] = useState(1);
  const [windowKey, setWindowKey] = useState('');
  const [sink, setSink] = useState<Sink>({ type: 'inbox', name: 'rerouted' });
  const [accepted, setAccepted] = useState(false);

  useEffect(() => {
    if (!open || !failure) return;
    if ('Batch' in failure.target) { setSeqStart(failure.target.Batch); setSeqEnd(failure.target.Batch); setWindowKey(''); }
    else setWindowKey(failure.target.Window);
    setAccepted(false);
  }, [open, failure]);

  if (!failure) return null;
  const isBatch = 'Batch' in failure.target;
  return (
    <ActionModal open={open} onClose={onClose} title={`${t('modal.rerouteTitle')} (#${failure.id})`} maxWidth="max-w-xl" submitLabel={t('detail.rerouteAction')} submitCls={BTN_DANGER} disabled={!client || !accepted} onSubmit={async () => {
      const scope = isBatch ? ({ type: 'batches', seq_start: seqStart, seq_end: seqEnd } as const) : ({ type: 'window', key: windowKey } as const);
      const res = await client!.rerouteDelivery(streamId, failure.lane, failure.shard, failure.id, { scope, sink, accept_duplicate_risk: true });
      notify('success', t('modal.rerouteSuccess', { count: res.rerouted }));
      onSuccess();
    }}>
      <p className="text-sm text-text-secondary">{t('modal.rerouteDesc')}</p>
      <div className="rounded-lg bg-bg-inset px-3 py-2 font-mono text-xs text-text-secondary">{streamId} · {failure.lane} · shard #{failure.shard} · {formatTarget(failure.target)}</div>
      {isBatch ? (
        <div className="grid gap-3 sm:grid-cols-2">
          <div><label className="mb-1 block text-xs text-text-secondary">{t('modal.seqStart')}</label><input type="number" min={1} value={seqStart} onChange={(e) => setSeqStart(Number(e.target.value))} className={`${INPUT_CLS} font-mono`} required /></div>
          <div><label className="mb-1 block text-xs text-text-secondary">{t('modal.seqEnd')}</label><input type="number" min={seqStart} value={seqEnd} onChange={(e) => setSeqEnd(Number(e.target.value))} className={`${INPUT_CLS} font-mono`} required /></div>
        </div>
      ) : (
        <div><label className="mb-1 block text-xs text-text-secondary">{t('modal.windowKey')}</label><input value={windowKey} onChange={(e) => setWindowKey(e.target.value)} className={`${INPUT_CLS} font-mono`} required /></div>
      )}
      <div><div className="mb-1.5 text-xs font-medium text-text-secondary">{t('modal.newSink')}</div><SinkEditor value={sink} onChange={setSink} /></div>
      <label className="flex items-start gap-2.5 rounded-lg border border-amber-500/30 bg-amber-500/10 p-3 text-xs text-amber-200 cursor-pointer">
        <input type="checkbox" checked={accepted} onChange={(e) => setAccepted(e.target.checked)} className="mt-0.5 accent-ember-500" />
        <span>{t('modal.duplicateRisk')}</span>
      </label>
    </ActionModal>
  );
}

export function IsolateModal({ streamId, failure, onClose, onSuccess }: {
  streamId: string; failure: ComputeFailure | null; onClose: () => void; onSuccess: () => void;
}) {
  const { t } = useI18n();
  const { client } = useAuth();
  const { notify } = useToast();
  const [busy, setBusy] = useState(false);
  if (!failure) return null;
  const confirm = async () => {
    if (!client) return;
    setBusy(true);
    try {
      await client.recoverComputeFailure(streamId, failure.shard, failure.id, { action: 'isolate' });
      notify('success', t('detail.isolatedSuccess', { id: failure.id }));
      onSuccess();
      onClose();
    } catch (ex) { notify('error', ex instanceof Error ? ex.message : String(ex)); }
    finally { setBusy(false); }
  };
  return (
    <ConfirmModal open onClose={onClose} onConfirm={confirm} busy={busy} destructive title={t('detail.confirmIsolateTitle')} confirmLabel={t('detail.isolateAction')} body={
      <div className="space-y-2"><p>{t('detail.confirmIsolateBody', { shard: failure.shard })}</p><div className="rounded-lg bg-bg-inset p-2.5 font-mono text-xs text-text-primary">{streamId} · #{failure.id} · {formatTarget(failure.target)}</div></div>
    } />
  );
}
