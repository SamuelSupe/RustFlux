import { useState, type ReactNode } from 'react';
import {
  ArrowRightLeft, Camera, Crown, Database, HardDrive, Network,
  ShieldCheck, Trash2, UserCheck, UserMinus, UserPlus,
} from 'lucide-react';
import type { ConfChange, NativePeerStatus } from '../api/types';
import {
  Alert, BTN_PRIMARY, BTN_SECONDARY, Card, ConfirmModal, INPUT_CLS, Modal,
  ProgressBar, useToast,
} from '../components/ui';
import { useI18n } from '../i18n';
import { useAuth, useOverview } from '../state';
import { formatBytes, formatNumber, parsePositiveNodeId, validatePeerEndpoint } from '../utils/core';

type PendingAction =
  | { kind: 'transfer'; nodeId?: number }
  | { kind: 'remove'; peer: NativePeerStatus }
  | { kind: 'demote'; peer: NativePeerStatus };

function Kpi({ label, value, icon, footer, tone = '' }: {
  label: string; value: ReactNode; icon: ReactNode; footer: ReactNode; tone?: string;
}) {
  return (
    <Card>
      <div className="flex items-start justify-between">
        <div>
          <div className="text-xs font-medium text-text-secondary">{label}</div>
          <div className={`mt-2 font-mono text-2xl font-semibold tabular-nums ${tone}`}>{value}</div>
        </div>
        {icon}
      </div>
      <div className="mt-3 flex items-center justify-between text-xs font-mono text-text-muted">{footer}</div>
    </Card>
  );
}

function PeerRow({ peer, canDemote, canRemove, busy, onAction, onPromote }: {
  peer: NativePeerStatus; canDemote: boolean; canRemove: boolean; busy: boolean;
  onAction: (a: PendingAction) => void; onPromote: (id: number) => void;
}) {
  const { t } = useI18n();
  const roleBadge = peer.is_leader
    ? { cls: 'border-ember-500/40 bg-ember-500/15 text-ember-300', label: t('cluster.roleLeader'), crown: true }
    : peer.member_role === 'voter'
      ? { cls: 'border-cobalt-500/35 bg-cobalt-500/15 text-cobalt-300', label: t('cluster.roleVoter'), crown: false }
      : { cls: 'border-amber-500/35 bg-amber-500/15 text-amber-300', label: t('cluster.roleLearner'), crown: false };
  const btn = 'inline-flex items-center gap-1 rounded-md border px-2 py-1 text-xs cursor-pointer disabled:opacity-50';

  return (
    <tr className="hover:bg-bg-elevated/40">
      <td className="py-3 font-mono font-medium">
        #{peer.node_id}
        {peer.is_self && <span className="ml-1.5 rounded bg-bg-elevated px-1.5 py-0.5 text-[10px] text-text-muted">self</span>}
      </td>
      <td className="py-3 font-mono text-xs text-text-secondary">{peer.url}</td>
      <td className="py-3">
        <span className={`inline-flex items-center gap-1 rounded-full border px-2.5 py-0.5 text-xs font-medium ${roleBadge.cls}`}>
          {roleBadge.crown && <Crown className="h-3 w-3" />}
          {roleBadge.label}
        </span>
      </td>
      <td className="py-3 font-mono text-xs">
        <div className="space-y-1">
          <span className="uppercase text-text-secondary">{peer.state}</span>
          {peer.snapshot_progress_pct != null && (
            <div className="w-24"><ProgressBar value={peer.snapshot_progress_pct} max={100} /></div>
          )}
        </div>
      </td>
      <td className="py-3 font-mono text-xs tabular-nums">
        <span>{formatNumber(peer.match_index)}</span>
        <span className={`ml-2 ${peer.replication_lag > 0 ? 'text-amber-300' : 'text-text-muted'}`}>
          lag {formatNumber(peer.replication_lag)}
        </span>
      </td>
      <td className="py-3 font-mono text-xs tabular-nums text-text-secondary">
        {peer.last_ack_ms != null ? `${peer.last_ack_ms} ms` : '—'}
        {peer.rpc_errors > 0 && <span className="ml-2 text-crimson-400">({peer.rpc_errors} err)</span>}
      </td>
      <td className="py-3">
        <span className={`inline-flex items-center gap-1.5 rounded-full border px-2.5 py-0.5 text-xs font-medium ${
          peer.healthy
            ? 'border-jade-500/30 bg-jade-500/15 text-jade-400'
            : 'border-crimson-500/30 bg-crimson-500/15 text-crimson-400'
        }`}>
          <span className={`h-1.5 w-1.5 rounded-full ${peer.healthy ? 'bg-jade-400' : 'bg-crimson-400 animate-pulse'}`} />
          {peer.healthy ? t('cluster.healthy') : t('cluster.unhealthy')}
        </span>
      </td>
      <td className="py-3 text-right">
        <div className="inline-flex flex-wrap items-center justify-end gap-1.5">
          {!peer.is_leader && peer.member_role === 'voter' && (
            <button type="button" disabled={busy} onClick={() => onAction({ kind: 'transfer', nodeId: peer.node_id })}
              className={`${btn} border-border-default bg-bg-elevated text-text-primary hover:border-ember-400`}>
              <ArrowRightLeft className="h-3 w-3" />{t('cluster.actionTransferHere')}
            </button>
          )}
          {peer.member_role === 'learner' && (
            <button type="button" disabled={busy} onClick={() => onPromote(peer.node_id)}
              className={`${btn} border-jade-500/35 bg-jade-500/15 text-jade-300 hover:bg-jade-500/25`}>
              <UserCheck className="h-3 w-3" />{t('cluster.actionPromote')}
            </button>
          )}
          {canDemote && (
            <button type="button" disabled={busy} onClick={() => onAction({ kind: 'demote', peer })}
              className={`${btn} border-border-default bg-bg-elevated text-text-secondary hover:text-amber-300`}>
              <UserMinus className="h-3 w-3" />{t('cluster.actionDemote')}
            </button>
          )}
          {canRemove && (
            <button type="button" disabled={busy} onClick={() => onAction({ kind: 'remove', peer })}
              className={`${btn} border-crimson-500/35 bg-crimson-500/10 text-crimson-300 hover:bg-crimson-500/20`}>
              <Trash2 className="h-3 w-3" />{t('cluster.actionRemove')}
            </button>
          )}
        </div>
      </td>
    </tr>
  );
}

export function ClusterPage() {
  const { t } = useI18n();
  const { client } = useAuth();
  const { overview, loading, refresh } = useOverview();
  const { notify } = useToast();

  const [busy, setBusy] = useState(false);
  const [addOpen, setAddOpen] = useState(false);
  const [newNodeId, setNewNodeId] = useState('');
  const [newUrl, setNewUrl] = useState('');
  const [formErr, setFormErr] = useState<string | null>(null);
  const [confirm, setConfirm] = useState<PendingAction | null>(null);

  if (!overview && loading) {
    return <div className="py-16 text-center text-sm text-text-muted">{t('common.loading')}</div>;
  }
  if (!overview) return null;

  const native = overview.native;

  const runOp = async (fn: () => Promise<string>): Promise<boolean> => {
    if (!client) return false;
    setBusy(true);
    let ok = false;
    try {
      notify('success', await fn());
      ok = true;
    } catch (err) {
      notify('error', err instanceof Error ? err.message : String(err));
      return false;
    } finally {
      setBusy(false);
      setConfirm(null);
    }
    if (ok) {
      try { await refresh(true); } catch { /* background polling will reconcile */ }
    }
    return true;
  };

  const runConfChange = (change: ConfChange) =>
    runOp(async () => {
      const res = await client!.changeClusterMember(change);
      return t('cluster.toastMemberUpdated', { index: res.membership.config_index });
    });

  const submitAddLearner = async (e: React.FormEvent) => {
    e.preventDefault();
    const id = parsePositiveNodeId(newNodeId);
    if (id === null) { setFormErr(t('cluster.invalidNodeId')); return; }
    const url = validatePeerEndpoint(newUrl);
    if (url === null) { setFormErr(t('cluster.invalidUrl')); return; }
    setFormErr(null);
    if (await runConfChange({ op: 'add_learner', node_id: id, url })) {
      setAddOpen(false);
      setNewNodeId('');
      setNewUrl('');
    }
  };

  if (!native) {
    return (
      <div className="space-y-6">
        <div>
          <h1 className="text-xl font-semibold tracking-tight">{t('cluster.title')}</h1>
          <p className="mt-0.5 text-sm text-text-secondary">{t('cluster.subtitle')}</p>
        </div>
        <Alert variant="info">{t('cluster.postgresNotice')}</Alert>
      </div>
    );
  }

  const quorumOk = native.healthy_voters >= native.quorum_size;

  return (
    <div className="space-y-6">
      <div className="flex flex-wrap items-center justify-between gap-3">
        <div>
          <h1 className="text-xl font-semibold tracking-tight">{t('cluster.title')}</h1>
          <p className="mt-0.5 text-sm text-text-secondary">{t('cluster.subtitle')}</p>
        </div>
        <div className="flex flex-wrap items-center gap-2">
          <button type="button" disabled={busy} className={BTN_SECONDARY} onClick={() => void runOp(async () => {
            const res = await client!.triggerSnapshot();
            return t('cluster.toastSnapshot', { index: formatNumber(res.last_included_index), size: formatBytes(res.size) });
          })}>
            <Camera className="h-4 w-4" />{t('cluster.actionSnapshot')}
          </button>
          {native.voter_count > 1 && (
            <button type="button" disabled={busy} onClick={() => setConfirm({ kind: 'transfer' })} className={BTN_SECONDARY}>
              <ArrowRightLeft className="h-4 w-4" />{t('cluster.actionTransferAuto')}
            </button>
          )}
          <button type="button" disabled={busy} onClick={() => setAddOpen(true)} className={BTN_PRIMARY}>
            <UserPlus className="h-4 w-4" />{t('cluster.actionAddLearner')}
          </button>
        </div>
      </div>

      <div className="grid gap-4 sm:grid-cols-2 xl:grid-cols-4">
        <Kpi
          label={t('cluster.quorumCard')}
          tone={quorumOk ? 'text-jade-400' : 'text-crimson-400'}
          value={`${native.healthy_voters} / ${native.voter_count}`}
          icon={<ShieldCheck className={`h-5 w-5 ${quorumOk ? 'text-jade-400' : 'text-crimson-400'}`} />}
          footer={<>
            <span className="font-sans">{quorumOk ? t('cluster.quorumHealthy') : t('cluster.quorumDegraded')}</span>
            <span>{t('cluster.quorumMeta', { quorum: native.quorum_size, learners: native.learner_count })}</span>
          </>}
        />
        <Kpi
          label={t('cluster.leaderCard')}
          tone="text-ember-300"
          value={<>{native.leader_id ? `#${native.leader_id}` : '—'}<span className="ml-2 text-sm font-normal text-text-secondary">term {native.term}</span></>}
          icon={<Crown className="h-5 w-5 text-ember-400" />}
          footer={<>
            <span>{t('cluster.leaseRemaining', { ms: native.lease_remaining_ms })}</span>
            <span className="max-w-[140px] truncate" title={native.cluster_id}>{native.cluster_id.slice(0, 12)}</span>
          </>}
        />
        <Kpi
          label={t('cluster.progressCard')}
          value={<>{formatNumber(native.last_applied)}<span className="ml-1.5 text-xs font-normal text-text-muted">/ {formatNumber(native.last_log_index)}</span></>}
          icon={<Database className="h-5 w-5 text-cobalt-300" />}
          footer={t('cluster.progressMeta', { commit: formatNumber(native.commit_index), snap: formatNumber(native.snapshot_index), conf: native.config_index })}
        />
        <Kpi
          label={t('cluster.diskCard')}
          value={formatBytes(native.wal_disk_bytes + native.snapshot_disk_bytes)}
          icon={<HardDrive className="h-5 w-5 text-ember-400" />}
          footer={t('cluster.diskMeta', { wal: formatBytes(native.wal_disk_bytes), snap: formatBytes(native.snapshot_disk_bytes), pending: native.pending_proposals })}
        />
      </div>

      <Card
        title={t('cluster.peersTitle')}
        icon={<Network className="h-4 w-4 text-ember-400" />}
        right={<span className="font-mono text-xs text-text-muted">{t('cluster.clusterId')}: {native.cluster_id || '—'}</span>}
      >
        <div className="overflow-x-auto">
          <table className="w-full text-left text-sm">
            <thead>
              <tr className="border-b border-border-subtle text-xs text-text-muted">
                {(['colNode', 'colEndpoint', 'colRole', 'colMode', 'colProgress', 'colAck', 'colHealth'] as const).map((k) => (
                  <th key={k} className="pb-2.5 font-medium">{t(`cluster.${k}`)}</th>
                ))}
                <th className="pb-2.5 text-right font-medium">{t('common.actions')}</th>
              </tr>
            </thead>
            <tbody className="divide-y divide-border-subtle">
              {native.peers.map((peer) => (
                <PeerRow
                  key={peer.node_id}
                  peer={peer}
                  canDemote={peer.member_role === 'voter' && native.voter_count > 1}
                  canRemove={peer.member_role === 'learner' || native.voter_count > 1}
                  busy={busy}
                  onAction={setConfirm}
                  onPromote={(id) => void runConfChange({ op: 'promote_voter', node_id: id })}
                />
              ))}
            </tbody>
          </table>
        </div>
      </Card>

      <Modal open={addOpen} onClose={() => { if (!busy) { setAddOpen(false); setFormErr(null); } }} title={t('cluster.addLearnerTitle')}>
        <form onSubmit={(e) => void submitAddLearner(e)} className="space-y-4">
          <p className="text-sm text-text-secondary">{t('cluster.addLearnerDesc')}</p>
          {formErr && <Alert variant="danger">{formErr}</Alert>}
          <div className="space-y-1.5">
            <label className="text-xs font-medium text-text-secondary">{t('cluster.nodeIdLabel')}</label>
            <input type="number" min={1} required value={newNodeId} onChange={(e) => setNewNodeId(e.target.value)} placeholder="4" className={INPUT_CLS} />
          </div>
          <div className="space-y-1.5">
            <label className="text-xs font-medium text-text-secondary">{t('cluster.urlLabel')}</label>
            <input type="url" required value={newUrl} onChange={(e) => setNewUrl(e.target.value)} placeholder="https://rustflux-control-3.rustflux-control-peers:8080" className={`${INPUT_CLS} font-mono`} />
          </div>
          <div className="flex justify-end gap-2 pt-2">
            <button type="button" disabled={busy} onClick={() => { setAddOpen(false); setFormErr(null); }} className={BTN_SECONDARY}>{t('common.cancel')}</button>
            <button type="submit" disabled={busy} className={BTN_PRIMARY}>{busy ? t('common.loading') : t('cluster.actionAddLearner')}</button>
          </div>
        </form>
      </Modal>

      {confirm && (
        <ConfirmModal
          open
          busy={busy}
          destructive={confirm.kind === 'remove'}
          onClose={() => { if (!busy) setConfirm(null); }}
          title={t(confirm.kind === 'transfer' ? 'cluster.confirmTransferTitle' : confirm.kind === 'demote' ? 'cluster.confirmDemoteTitle' : 'cluster.confirmRemoveTitle')}
          body={
            confirm.kind === 'transfer'
              ? t('cluster.confirmTransferBody', { node: confirm.nodeId ?? 'auto' })
              : confirm.kind === 'demote'
                ? t('cluster.confirmDemoteBody', { node: confirm.peer.node_id })
                : t('cluster.confirmRemoveBody', { node: confirm.peer.node_id, url: confirm.peer.url })
          }
          confirmLabel={t(confirm.kind === 'remove' ? 'cluster.actionRemove' : confirm.kind === 'demote' ? 'cluster.actionDemote' : 'cluster.actionTransferAuto')}
          onConfirm={() => {
            if (confirm.kind === 'transfer') {
              return runOp(async () => {
                const res = await client!.transferLeader(confirm.nodeId);
                return t('cluster.toastTransferred', { node: res.new_leader_id });
              }).then(() => {});
            }
            return runConfChange(
              confirm.kind === 'demote'
                ? { op: 'demote_learner', node_id: confirm.peer.node_id }
                : { op: 'remove_node', node_id: confirm.peer.node_id },
            ).then(() => {});
          }}
        />
      )}
    </div>
  );
}
