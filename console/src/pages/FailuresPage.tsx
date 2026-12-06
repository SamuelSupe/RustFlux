import { useMemo, useState } from 'react';
import { Link } from 'react-router-dom';
import { AlertTriangle, CheckCircle2, ShieldAlert, Shuffle } from 'lucide-react';
import type { ComputeFailure, DeliveryFailure } from '../api/types';
import { ComputeFailureRow, DeliveryFailureRow, IsolateModal, RerouteModal } from '../components/ops';
import { BTN_PRIMARY, BTN_SECONDARY, CARD_CLS, useToast } from '../components/ui';
import { useI18n } from '../i18n';
import { useAuth, useOverview } from '../state';
import { formatBytes } from '../utils/core';

type Tab = 'all' | 'compute' | 'blocked' | 'delivery' | 'quarantine';

export function FailuresPage() {
  const { t } = useI18n();
  const { client } = useAuth();
  const { overview, refresh } = useOverview();
  const { notify } = useToast();
  const [tab, setTab] = useState<Tab>('all');
  const [retryingKey, setRetryingKey] = useState<string | null>(null);
  const [isolateCtx, setIsolateCtx] = useState<{ streamId: string; failure: ComputeFailure } | null>(null);
  const [rerouteCtx, setRerouteCtx] = useState<{ streamId: string; failure: DeliveryFailure } | null>(null);

  const data = useMemo(() => {
    const streams = overview?.streams ?? [];
    const compute = streams.flatMap((s) => s.compute_failures.map((f) => ({ streamId: s.stream_id, rev: s.revision, f })));
    const blocked = streams.flatMap((s) => s.compute_blocked.map((b) => ({ streamId: s.stream_id, b })));
    const delivery = streams.flatMap((s) => s.delivery_failures.map((f) => ({ streamId: s.stream_id, f })));
    const quarantine = streams.filter((s) => s.isolated_compute_count > 0);
    return { compute, blocked, delivery, quarantine, total: compute.length + blocked.length + delivery.length + quarantine.length };
  }, [overview]);

  const retryCompute = async (streamId: string, rev: number, f: ComputeFailure) => {
    if (!client) return;
    const key = `${streamId}:${f.shard}:${f.id}`;
    setRetryingKey(key);
    try {
      await client.recoverComputeFailure(streamId, f.shard, f.id, { action: 'retry', revision: rev });
      notify('success', t('detail.retrySubmitted', { rev }));
      void refresh(true);
    } catch (ex) { notify('error', ex instanceof Error ? ex.message : String(ex)); }
    finally { setRetryingKey(null); }
  };

  const tabs: { id: Tab; label: string; count: number }[] = [
    { id: 'all', label: t('failures.tabAll'), count: data.total },
    { id: 'compute', label: t('failures.tabCompute'), count: data.compute.length },
    { id: 'blocked', label: t('failures.tabBlocked'), count: data.blocked.length },
    { id: 'delivery', label: t('failures.tabDelivery'), count: data.delivery.length },
    { id: 'quarantine', label: t('failures.tabQuarantine'), count: data.quarantine.length },
  ];
  const show = (s: Exclude<Tab, 'all'>) => tab === 'all' || tab === s;

  return (
    <div className="space-y-5">
      <div>
        <h1 className="text-xl font-semibold tracking-tight">{t('failures.title')}</h1>
        <p className="mt-0.5 text-sm text-text-secondary">{t('failures.subtitle')}</p>
      </div>

      <div className="flex flex-wrap gap-1.5">
        {tabs.map((item) => (
          <button key={item.id} type="button" onClick={() => setTab(item.id)} className={`inline-flex items-center gap-2 rounded-lg px-3 py-1.5 text-xs font-medium transition cursor-pointer ${tab === item.id ? 'border border-ember-500/40 bg-ember-500/15 text-ember-300' : 'border border-border-subtle bg-bg-surface text-text-secondary hover:text-text-primary'}`}>
            <span>{item.label}</span>
            <span className="rounded-full bg-bg-inset px-1.5 py-0.5 font-mono text-[11px]">{item.count}</span>
          </button>
        ))}
      </div>

      {data.total === 0 ? (
        <div className={`${CARD_CLS} flex flex-col items-center gap-2 py-14 text-center`}>
          <CheckCircle2 className="h-9 w-9 text-jade-400" />
          <p className="text-sm text-text-secondary">{t('failures.allClear')}</p>
        </div>
      ) : (
        <div className="space-y-4">
          {show('blocked') && data.blocked.length > 0 && (
            <section className={`${CARD_CLS} divide-y divide-border-subtle`}>
              <div className="flex items-center gap-2 px-5 py-3 text-sm font-semibold text-crimson-300"><ShieldAlert className="h-4 w-4" />{t('detail.blockedTitle')} ({data.blocked.length})</div>
              {data.blocked.map(({ streamId, b }, i) => (
                <div key={`${streamId}-${b.shard}-${i}`} className="flex flex-wrap items-center justify-between gap-3 px-5 py-3.5 text-sm">
                  <div className="font-mono text-xs space-y-0.5">
                    <div><Link to={`/streams/${encodeURIComponent(streamId)}`} className="font-semibold text-ember-300 hover:underline">{streamId}</Link> <span className="text-text-muted">shard #{b.shard} · seq {b.seq_start} · {b.limit.phase}</span></div>
                    <div className="text-crimson-300">observed {formatBytes(b.limit.observed_bytes)} &gt; limit {formatBytes(b.limit.limit_bytes)}</div>
                  </div>
                  <Link to={`/pipelines/${encodeURIComponent(streamId)}/edit`} className={BTN_PRIMARY}>{t('detail.raiseStateBudget')}</Link>
                </div>
              ))}
            </section>
          )}

          {show('compute') && data.compute.length > 0 && (
            <section className={`${CARD_CLS} divide-y divide-border-subtle px-5`}>
              <div className="flex items-center gap-2 py-3 text-sm font-semibold text-amber-300"><AlertTriangle className="h-4 w-4" />{t('detail.computeFailuresTitle')} ({data.compute.length})</div>
              {data.compute.map(({ streamId, rev, f }) => (
                <ComputeFailureRow key={`${streamId}:${f.shard}:${f.id}`} streamId={streamId} rev={rev} failure={f} showStreamLink busy={retryingKey === `${streamId}:${f.shard}:${f.id}`} onRetry={() => void retryCompute(streamId, rev, f)} onIsolate={() => setIsolateCtx({ streamId, failure: f })} />
              ))}
            </section>
          )}

          {show('delivery') && data.delivery.length > 0 && (
            <section className={`${CARD_CLS} divide-y divide-border-subtle px-5`}>
              <div className="flex items-center gap-2 py-3 text-sm font-semibold text-ember-300"><Shuffle className="h-4 w-4" />{t('detail.deliveryFailuresTitle')} ({data.delivery.length})</div>
              {data.delivery.map(({ streamId, f }) => (
                <DeliveryFailureRow key={`${streamId}:${f.lane}:${f.shard}:${f.id}`} streamId={streamId} failure={f} showStreamLink onReroute={() => setRerouteCtx({ streamId, failure: f })} />
              ))}
            </section>
          )}

          {show('quarantine') && data.quarantine.length > 0 && (
            <section className={`${CARD_CLS} divide-y divide-border-subtle`}>
              <div className="px-5 py-3 text-sm font-semibold">{t('failures.tabQuarantine')} ({data.quarantine.length})</div>
              {data.quarantine.map((s) => (
                <div key={s.stream_id} className="flex items-center justify-between px-5 py-3 text-sm">
                  <div>
                    <Link to={`/streams/${encodeURIComponent(s.stream_id)}?tab=quarantine`} className="font-mono font-medium text-ember-300 hover:underline">{s.stream_id}</Link>
                    <span className="ml-3 text-xs text-amber-300">{t('overview.quarantinedCount', { count: s.isolated_compute_count })}</span>
                  </div>
                  <Link to={`/streams/${encodeURIComponent(s.stream_id)}?tab=quarantine`} className={BTN_SECONDARY}>{t('failures.goToStream')}</Link>
                </div>
              ))}
            </section>
          )}
        </div>
      )}

      {isolateCtx && <IsolateModal streamId={isolateCtx.streamId} failure={isolateCtx.failure} onClose={() => setIsolateCtx(null)} onSuccess={() => void refresh(true)} />}
      {rerouteCtx && <RerouteModal open streamId={rerouteCtx.streamId} failure={rerouteCtx.failure} onClose={() => setRerouteCtx(null)} onSuccess={() => void refresh(true)} />}
    </div>
  );
}
