import React, { useMemo, useState } from 'react';
import { ArchiveRestore, CheckCircle2, ShieldAlert } from 'lucide-react';
import { Alert, BTN_PRIMARY, Card, INPUT_CLS, useToast } from '../components/ui';
import { useI18n } from '../i18n';
import { useAuth, useOverview } from '../state';
import { isValidStreamName, parseSha256Input } from '../utils/core';

export function RestorePage() {
  const { t } = useI18n();
  const { client } = useAuth();
  const { overview, refresh } = useOverview();
  const { notify } = useToast();

  const [streamId, setStreamId] = useState('');
  const [epoch, setEpoch] = useState('1');
  const [shaInput, setShaInput] = useState('');
  const [busy, setBusy] = useState(false);
  const [error, setError] = useState<string | null>(null);

  const parsedSha = useMemo(() => parseSha256Input(shaInput), [shaInput]);
  const streamValid = isValidStreamName(streamId.trim());
  const epochNum = Number(epoch);
  const canSubmit = Boolean(
    client && overview?.restore_mode && overview.storage_configured && streamValid && Number.isInteger(epochNum) && epochNum > 0 && parsedSha && !busy,
  );

  const onSubmit = async (e: React.FormEvent) => {
    e.preventDefault();
    if (!canSubmit || !client || !parsedSha) return;
    setBusy(true);
    setError(null);
    try {
      const id = streamId.trim();
      await client.restoreStream(id, epochNum, parsedSha);
      notify('success', t('restore.success', { stream: id, epoch: epochNum }));
      setStreamId('');
      setShaInput('');
      void refresh(true);
    } catch (ex) {
      setError(ex instanceof Error ? ex.message : String(ex));
    } finally {
      setBusy(false);
    }
  };

  return (
    <div className="space-y-6">
      <div>
        <h1 className="text-xl font-semibold tracking-tight">{t('restore.title')}</h1>
        <p className="mt-0.5 text-sm text-text-secondary">{t('restore.subtitle')}</p>
      </div>

      {overview && !overview.restore_mode && <Alert variant="warning">{t('restore.modeNotReady')}</Alert>}
      {overview?.restore_mode && <Alert variant="success">{t('restore.modeReady')}</Alert>}
      {overview && !overview.storage_configured && <Alert variant="danger">{t('restore.noStorage')}</Alert>}

      <div className="grid gap-6 lg:grid-cols-3">
        <Card title={t('restore.submit')} icon={<ArchiveRestore className="h-4 w-4 text-ember-400" />} className="lg:col-span-2">
          <form onSubmit={(e) => void onSubmit(e)} className="space-y-4">
            <div className="grid gap-4 sm:grid-cols-3">
              <div className="sm:col-span-2">
                <label className="mb-1 block text-xs font-medium text-text-secondary">{t('restore.streamId')}</label>
                <input value={streamId} onChange={(e) => setStreamId(e.target.value)} placeholder="orders" className={`${INPUT_CLS} font-mono`} />
              </div>
              <div>
                <label className="mb-1 block text-xs font-medium text-text-secondary">{t('restore.epoch')}</label>
                <input type="number" min={1} value={epoch} onChange={(e) => setEpoch(e.target.value)} className={`${INPUT_CLS} font-mono`} />
              </div>
            </div>

            <div>
              <label className="mb-1 block text-xs font-medium text-text-secondary">{t('restore.sha256')}</label>
              <textarea
                rows={3}
                value={shaInput}
                onChange={(e) => setShaInput(e.target.value)}
                placeholder="0123456789abcdef... or [1, 35, 69, ...]"
                className={`${INPUT_CLS} font-mono text-xs`}
              />
              {shaInput.trim() && (
                <p className={`mt-1.5 flex items-center gap-1.5 text-xs ${parsedSha ? 'text-jade-400' : 'text-crimson-400'}`}>
                  {parsedSha ? <CheckCircle2 className="h-3.5 w-3.5" /> : <ShieldAlert className="h-3.5 w-3.5" />}
                  {parsedSha ? t('restore.sha256Parsed') : t('restore.sha256Invalid')}
                </p>
              )}
            </div>

            {error && <Alert variant="danger">{error}</Alert>}

            <button type="submit" disabled={!canSubmit} className={BTN_PRIMARY}>
              <ArchiveRestore className="h-4 w-4" />
              {busy ? t('restore.submitting') : t('restore.submit')}
            </button>
          </form>
        </Card>

        <Card title={t('restore.checklistTitle')}>
          <ol className="list-decimal space-y-3 pl-4 text-sm text-text-secondary">
            <li>{t('restore.check1')}</li>
            <li>{t('restore.check2')}</li>
            <li>{t('restore.check3')}</li>
          </ol>
        </Card>
      </div>
    </div>
  );
}
