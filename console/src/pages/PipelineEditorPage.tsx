import { useCallback, useEffect, useState, type ReactNode } from 'react';
import { Link, useNavigate, useParams } from 'react-router-dom';
import { ArrowLeft, CheckCircle2, Code2, Layers, Plus, Rocket, Sparkles, Trash2, Wand2 } from 'lucide-react';
import { SchemaBuilder, SinkEditor } from '../components/ops';
import { Alert, BTN_GHOST, BTN_PRIMARY, BTN_SECONDARY, Card, INPUT_CLS, SELECT_CLS, useToast } from '../components/ui';
import { useI18n } from '../i18n';
import { useAuth, useOverview } from '../state';
import {
  buildPayloadFromEditor, editorStateFromPayload, fixDqlSourcePrefix, formatBytes,
  formatDqlStreamIdent, initialEditorState, isDqlSourceValidForStream, isValidStreamName,
  PIPELINE_TEMPLATES, type EditorState,
} from '../utils/core';

const MIB = 1024 * 1024;
const Field = ({ label, hint, children }: { label: ReactNode; hint?: ReactNode; children: ReactNode }) => (
  <div>
    <label className="mb-1 block text-xs font-medium text-text-secondary">{label}</label>
    {children}
    {hint}
  </div>
);

export function PipelineEditorPage() {
  const { streamId } = useParams<{ streamId: string }>();
  return <PipelineEditor key={streamId} editStreamId={streamId} />;
}

function PipelineEditor({ editStreamId }: { editStreamId?: string }) {
  const isEdit = Boolean(editStreamId);
  const navigate = useNavigate();
  const { t } = useI18n();
  const { client } = useAuth();
  const { refresh } = useOverview();
  const { notify } = useToast();

  const [streamId, setStreamId] = useState(editStreamId ?? 'logs');
  const [mode, setMode] = useState<'visual' | 'json'>('visual');
  const [state, setState] = useState<EditorState>(initialEditorState);
  const [jsonText, setJsonText] = useState(() => JSON.stringify(buildPayloadFromEditor(initialEditorState()), null, 2));
  const [loading, setLoading] = useState(isEdit);
  const [loadError, setLoadError] = useState<string | null>(null);
  const [validating, setValidating] = useState(false);
  const [deploying, setDeploying] = useState(false);
  const [error, setError] = useState<string | null>(null);
  const [validResult, setValidResult] = useState<{ compiledSql?: string } | null>(null);

  const patch = (p: Partial<EditorState>) => { setState((prev) => ({ ...prev, ...p })); setValidResult(null); };

  useEffect(() => {
    if (!isEdit || !client || !editStreamId) return;
    const request = new AbortController();
    setLoading(true);
    setLoadError(null);
    client.getPipeline(editStreamId, request.signal)
      .then((view) => {
        if (request.signal.aborted) return;
        const raw = view.pipeline as unknown as Record<string, unknown>;
        setState(editorStateFromPayload(raw, editStreamId));
        setJsonText(JSON.stringify(raw, null, 2));
      })
      .catch((ex) => { if (!request.signal.aborted) setLoadError(ex instanceof Error ? ex.message : String(ex)); })
      .finally(() => { if (!request.signal.aborted) setLoading(false); });
    return () => request.abort();
  }, [isEdit, client, editStreamId]);

  const switchMode = (next: 'visual' | 'json') => {
    if (next === mode) return;
    setError(null);
    if (next === 'json') { setJsonText(JSON.stringify(buildPayloadFromEditor(state), null, 2)); setMode('json'); return; }
    try { setState(editorStateFromPayload(JSON.parse(jsonText) as Record<string, unknown>, streamId)); setMode('visual'); }
    catch (ex) { setError(t('editor.jsonParseError', { msg: ex instanceof Error ? ex.message : String(ex) })); }
  };

  const applyTemplate = (id: string) => {
    const tpl = PIPELINE_TEMPLATES.find((x) => x.id === id);
    if (!tpl) return;
    setError(null); setValidResult(null);
    const targetStream = isEdit ? streamId : tpl.streamName;
    if (!isEdit) setStreamId(tpl.streamName);
    setState(editorStateFromPayload(tpl.payload, targetStream));
    setJsonText(JSON.stringify(tpl.payload, null, 2));
  };

  const trimmedId = streamId.trim();
  const idValid = isValidStreamName(trimmedId);
  const noLane = mode === 'visual' && !state.rawEnabled && !state.computeEnabled;
  const dqlMismatch = mode === 'visual' && state.computeEnabled && state.queryMode === 'dql' && idValid && !isDqlSourceValidForStream(state.dql, trimmedId);

  const resolvePayload = useCallback((): Record<string, unknown> | null => {
    if (!idValid) { setError(t('editor.invalidStreamId')); return null; }
    if (noLane) { setError(t('editor.noLaneEnabled')); return null; }
    if (mode === 'visual') return buildPayloadFromEditor(state);
    try { return JSON.parse(jsonText) as Record<string, unknown>; }
    catch (ex) { setError(t('editor.jsonParseError', { msg: ex instanceof Error ? ex.message : String(ex) })); return null; }
  }, [idValid, noLane, mode, state, jsonText, t]);

  const onValidate = useCallback(async () => {
    if (!client || loading || loadError || validating || deploying) return;
    const payload = resolvePayload();
    if (!payload) return;
    setValidating(true); setError(null); setValidResult(null);
    try {
      const res = await client.validatePipeline(trimmedId, payload);
      setValidResult({ compiledSql: res.compiled_sql });
      notify('success', t('editor.validationPassed'));
    } catch (ex) { setError(ex instanceof Error ? ex.message : String(ex)); }
    finally { setValidating(false); }
  }, [client, loading, loadError, validating, deploying, resolvePayload, trimmedId, notify, t]);

  const onDeploy = async () => {
    if (!client) return;
    const payload = resolvePayload();
    if (!payload) return;
    setDeploying(true); setError(null);
    try {
      const view = await client.putPipeline(trimmedId, payload);
      notify('success', t('editor.saveSuccess', { rev: view.revision }));
      await refresh(true);
      navigate(`/streams/${encodeURIComponent(trimmedId)}`);
    } catch (ex) { setError(ex instanceof Error ? ex.message : String(ex)); }
    finally { setDeploying(false); }
  };

  useEffect(() => {
    const onKey = (e: KeyboardEvent) => { if ((e.metaKey || e.ctrlKey) && e.key === 'Enter') { e.preventDefault(); void onValidate(); } };
    window.addEventListener('keydown', onKey);
    return () => window.removeEventListener('keydown', onKey);
  }, [onValidate]);

  if (loading) return <div className="py-16 text-center text-sm text-text-muted">{t('common.loading')}</div>;
  if (loadError) return (
    <div className="space-y-4">
      <Link to="/streams" className="inline-flex items-center gap-1 text-xs text-text-muted hover:text-text-primary">
        <ArrowLeft className="h-3.5 w-3.5" />{t('common.back')}
      </Link>
      <Alert variant="danger">{loadError}</Alert>
    </div>
  );

  return (
    <div className="space-y-5">
      <div className="flex flex-wrap items-center justify-between gap-3">
        <div>
          <Link to={isEdit ? `/streams/${encodeURIComponent(editStreamId!)}` : '/streams'} className="inline-flex items-center gap-1 text-xs text-text-muted hover:text-text-primary">
            <ArrowLeft className="h-3.5 w-3.5" />{t('common.back')}
          </Link>
          <h1 className="mt-1 text-xl font-semibold tracking-tight">{isEdit ? t('editor.editTitle', { stream: editStreamId! }) : t('editor.createTitle')}</h1>
        </div>
        <div className="flex flex-wrap items-center gap-2">
          <select value="" onChange={(e) => applyTemplate(e.target.value)} className={`${SELECT_CLS} !w-auto text-xs`}>
            <option value="">{t('editor.loadTemplate')}</option>
            {PIPELINE_TEMPLATES.map((tpl) => <option key={tpl.id} value={tpl.id}>{t(tpl.labelKey)}</option>)}
          </select>
          <div className="inline-flex rounded-lg border border-border-default bg-bg-inset p-0.5 text-xs">
            <button type="button" onClick={() => switchMode('visual')} className={`rounded-md px-2.5 py-1 font-medium cursor-pointer ${mode === 'visual' ? 'bg-ember-500/20 text-ember-300' : 'text-text-secondary'}`}><Layers className="mr-1 inline h-3.5 w-3.5" />{t('editor.visualMode')}</button>
            <button type="button" onClick={() => switchMode('json')} className={`rounded-md px-2.5 py-1 font-medium cursor-pointer ${mode === 'json' ? 'bg-ember-500/20 text-ember-300' : 'text-text-secondary'}`}><Code2 className="mr-1 inline h-3.5 w-3.5" />{t('editor.jsonMode')}</button>
          </div>
          <button type="button" onClick={() => void onValidate()} disabled={validating || deploying} className={BTN_SECONDARY} title={t('editor.validateShortcut')}><Sparkles className="h-3.5 w-3.5" />{validating ? t('editor.validating') : t('editor.validate')}</button>
          <button type="button" onClick={() => void onDeploy()} disabled={deploying || validating || noLane} className={BTN_PRIMARY}><Rocket className="h-3.5 w-3.5" />{deploying ? t('editor.deploying') : t('editor.deploy')}</button>
        </div>
      </div>

      {error && <Alert variant="danger">{error}</Alert>}
      {noLane && <Alert variant="warning">{t('editor.noLaneEnabled')}</Alert>}
      {validResult && (
        <Alert variant="success" className="space-y-2">
          <div className="flex items-center gap-2 font-medium"><CheckCircle2 className="h-4 w-4" />{t('editor.validationPassed')}</div>
          {validResult.compiledSql && <div><div className="mb-1 text-xs opacity-80">{t('editor.compiledSqlPreview')}</div><pre className="overflow-auto rounded bg-bg-inset p-2.5 font-mono text-xs text-text-primary">{validResult.compiledSql}</pre></div>}
        </Alert>
      )}

      {mode === 'json' ? (
        <Card title={t('editor.jsonMode')}>
          <div className="mb-3 max-w-sm"><Field label={t('editor.streamId')}><input value={streamId} disabled={isEdit} onChange={(e) => setStreamId(e.target.value)} className={`${INPUT_CLS} font-mono`} /></Field></div>
          <textarea rows={24} spellCheck={false} value={jsonText} onChange={(e) => { setJsonText(e.target.value); setValidResult(null); }} className={`${INPUT_CLS} font-mono text-xs leading-relaxed`} />
        </Card>
      ) : (
        <div className="space-y-5">
          <Card title={t('editor.sectionBasic')}>
            <div className="grid gap-4 sm:grid-cols-2 lg:grid-cols-3">
              <Field label={t('editor.streamId')} hint={<p className={`mt-1 text-[11px] ${idValid ? 'text-text-muted' : 'text-crimson-400'}`}>{idValid ? t('editor.streamIdHint') : t('editor.invalidStreamId')}</p>}>
                <input value={streamId} disabled={isEdit} onChange={(e) => setStreamId(e.target.value)} className={`${INPUT_CLS} font-mono`} />
              </Field>
              <Field label={<>{t('editor.shards')} {isEdit && <span className="text-text-muted">({t('editor.shardsLocked')})</span>}</>}>
                <input type="number" min={1} max={1024} disabled={isEdit} value={state.shards} onChange={(e) => { const v = Math.max(1, Number(e.target.value)); patch({ shards: v, parallelism: Math.min(state.parallelism, v) }); }} className={`${INPUT_CLS} font-mono`} />
              </Field>
              <Field label={t('editor.parallelism')}>
                <input type="number" min={1} max={state.shards} value={state.parallelism} onChange={(e) => patch({ parallelism: Math.max(1, Math.min(state.shards, Number(e.target.value))) })} className={`${INPUT_CLS} font-mono`} />
              </Field>
              <Field label={t('editor.idleSuspendMs')}>
                <input type="number" min={1000} value={state.idleSuspendMs} onChange={(e) => patch({ idleSuspendMs: e.target.value })} placeholder="90000" className={`${INPUT_CLS} font-mono`} />
              </Field>
              <Field label={<>{t('editor.maxBacklogBytes')} <span className="font-mono text-ember-300">({formatBytes(state.maxBacklogBytes)})</span></>}>
                <input type="number" min={1} value={state.maxBacklogBytes} onChange={(e) => patch({ maxBacklogBytes: Math.max(1, Number(e.target.value)) })} className={`${INPUT_CLS} font-mono`} />
              </Field>
              <div>
                <div className="mb-1 flex items-center justify-between gap-2">
                  <label className="text-xs font-medium text-text-secondary">{t('editor.maxStateBytes')} <span className="font-mono text-ember-300">({formatBytes(state.maxStateBytes)})</span></label>
                  <div className="flex gap-1">{[16, 32, 64].map((m) => <button key={m} type="button" onClick={() => patch({ maxStateBytes: m * MIB })} className="rounded bg-bg-elevated px-1.5 py-0.5 font-mono text-[10px] text-text-secondary hover:text-ember-300 cursor-pointer">{m}M</button>)}</div>
                </div>
                <input type="number" min={1} max={64 * MIB} value={state.maxStateBytes} onChange={(e) => patch({ maxStateBytes: Math.max(1, Number(e.target.value)) })} className={`${INPUT_CLS} font-mono`} />
              </div>
            </div>
            <label className="mt-4 inline-flex items-center gap-2 text-sm text-text-secondary cursor-pointer">
              <input type="checkbox" checked={state.autoscale} onChange={(e) => patch({ autoscale: e.target.checked })} className="accent-ember-500" />{t('editor.autoscale')}
            </label>
          </Card>

          <Card title={t('editor.sectionRaw')} right={<label className="inline-flex items-center gap-2 text-xs font-medium text-text-secondary cursor-pointer"><input type="checkbox" checked={state.rawEnabled} onChange={(e) => patch({ rawEnabled: e.target.checked })} className="accent-ember-500" />{t('editor.enableRaw')}</label>}>
            {state.rawEnabled ? <SinkEditor value={state.rawSink} onChange={(rawSink) => patch({ rawSink })} allowStream /> : <p className="text-xs text-text-muted">{t('common.disabled')}</p>}
          </Card>

          <Card title={t('editor.sectionCompute')} right={<label className="inline-flex items-center gap-2 text-xs font-medium text-text-secondary cursor-pointer"><input type="checkbox" checked={state.computeEnabled} onChange={(e) => patch({ computeEnabled: e.target.checked })} className="accent-ember-500" />{t('editor.enableCompute')}</label>}>
            {!state.computeEnabled ? <p className="text-xs text-text-muted">{t('common.disabled')}</p> : (
              <div className="space-y-6">
                <div className="flex flex-wrap items-center justify-between gap-3">
                  <div className="text-xs font-medium text-text-secondary">{t('editor.queryLang')}</div>
                  <div className="inline-flex rounded-lg border border-border-default bg-bg-inset p-0.5 text-xs">
                    {(['sql', 'dql'] as const).map((m) => <button key={m} type="button" onClick={() => patch({ queryMode: m })} className={`rounded-md px-3 py-1 font-mono uppercase cursor-pointer ${state.queryMode === m ? 'bg-ember-500/20 text-ember-300' : 'text-text-secondary'}`}>{m}</button>)}
                  </div>
                </div>
                {state.queryMode === 'dql' && <Alert variant="info">{t('editor.dqlNotice')}</Alert>}
                <div><div className="mb-1.5 text-xs font-semibold text-text-secondary">{t('editor.computeSink')}</div><SinkEditor value={state.computeSink} onChange={(computeSink) => patch({ computeSink })} /></div>
                <div><div className="mb-2 text-xs font-semibold text-text-secondary">{t('editor.schemaTitle')}</div><SchemaBuilder schema={state.schema} onChange={(schema) => patch({ schema })} /></div>

                <div className="space-y-3 rounded-lg border border-border-subtle bg-bg-inset/50 p-4">
                  <div className="text-xs font-semibold text-text-primary">{t('editor.windowSection')}</div>
                  <div className="grid gap-3 sm:grid-cols-3">
                    <Field label={t('editor.windowMs')}><input type="number" min={100} value={state.windowMs} onChange={(e) => patch({ windowMs: e.target.value })} placeholder="60000" className={`${INPUT_CLS} font-mono`} /></Field>
                    <Field label={t('editor.maxOpenWindows')}><input type="number" min={1} value={state.maxOpenWindows} onChange={(e) => patch({ maxOpenWindows: Math.max(1, Number(e.target.value)) })} className={`${INPUT_CLS} font-mono`} /></Field>
                    <div>
                      <div className="mb-1 flex items-center justify-between">
                        <label className="text-xs text-text-secondary">{t('editor.maxInputBytes')} <span className="font-mono text-ember-300">({formatBytes(state.maxWindowInputBytes)})</span></label>
                        <div className="flex gap-1">{[64, 256, 1024].map((m) => <button key={m} type="button" onClick={() => patch({ maxWindowInputBytes: m * MIB })} className="rounded bg-bg-elevated px-1 py-0.5 font-mono text-[10px] text-text-secondary hover:text-ember-300 cursor-pointer">{m >= 1024 ? '1G' : `${m}M`}</button>)}</div>
                      </div>
                      <input type="number" min={1} value={state.maxWindowInputBytes} onChange={(e) => patch({ maxWindowInputBytes: Math.max(1, Number(e.target.value)) })} className={`${INPUT_CLS} font-mono`} />
                    </div>
                  </div>
                  <div className="flex flex-wrap gap-5 pt-1 text-xs text-text-secondary">
                    <label className="inline-flex items-center gap-2 cursor-pointer"><input type="checkbox" checked={state.eventTime} onChange={(e) => patch({ eventTime: e.target.checked })} className="accent-ember-500" />{t('editor.eventTime')}</label>
                    <label className="inline-flex items-center gap-2 cursor-pointer"><input type="checkbox" checked={state.globalWindow} onChange={(e) => patch({ globalWindow: e.target.checked })} className="accent-ember-500" />{t('editor.globalWindow')}</label>
                  </div>
                </div>

                {state.queryMode === 'dql' ? (
                  <div className="space-y-2">
                    <Field label={t('editor.dqlQuery')}><textarea rows={4} spellCheck={false} value={state.dql} onChange={(e) => patch({ dql: e.target.value })} className={`${INPUT_CLS} font-mono text-xs`} /></Field>
                    {dqlMismatch && (
                      <Alert variant="warning" className="flex flex-wrap items-center justify-between gap-2">
                        <span className="text-xs">{t('editor.dqlStreamMismatch', { stream: trimmedId })}</span>
                        <button type="button" onClick={() => patch({ dql: fixDqlSourcePrefix(state.dql, trimmedId) })} className={BTN_SECONDARY}><Wand2 className="h-3.5 w-3.5" />{t('editor.dqlFixPrefix', { target: formatDqlStreamIdent(trimmedId) })}</button>
                      </Alert>
                    )}
                  </div>
                ) : (
                  <div className="space-y-5">
                    <div className="space-y-2">
                      <div className="flex items-center justify-between">
                        <span className="text-xs font-semibold text-text-secondary">{t('editor.stagesTitle')}</span>
                        <button type="button" disabled={state.stages.length >= 16} onClick={() => patch({ stages: [...state.stages, { name: `stage_${state.stages.length + 1}`, sql: 'SELECT * FROM input' }] })} className={BTN_SECONDARY}><Plus className="h-3.5 w-3.5" />{t('editor.addStage')}</button>
                      </div>
                      {state.stages.map((st, idx) => (
                        <div key={idx} className="space-y-2 rounded-lg border border-border-subtle bg-bg-inset/50 p-3">
                          <div className="flex items-center gap-2">
                            <input value={st.name} placeholder={t('editor.stageName')} onChange={(e) => patch({ stages: state.stages.map((x, i) => (i === idx ? { ...x, name: e.target.value } : x)) })} className={`${INPUT_CLS} max-w-xs font-mono text-xs`} />
                            <button type="button" onClick={() => patch({ stages: state.stages.filter((_, i) => i !== idx) })} className={`${BTN_GHOST} text-crimson-400`}><Trash2 className="h-3.5 w-3.5" /></button>
                          </div>
                          <textarea rows={2} spellCheck={false} value={st.sql} onChange={(e) => patch({ stages: state.stages.map((x, i) => (i === idx ? { ...x, sql: e.target.value } : x)) })} className={`${INPUT_CLS} font-mono text-xs`} />
                        </div>
                      ))}
                    </div>

                    <div className="space-y-3 rounded-lg border border-border-subtle bg-bg-inset/50 p-4">
                      <label className="inline-flex items-center gap-2 text-xs font-semibold text-text-primary cursor-pointer">
                        <input type="checkbox" checked={state.incrementalEnabled} onChange={(e) => patch({ incrementalEnabled: e.target.checked })} className="accent-ember-500" />
                        {t('editor.incrementalTitle')} — {t('editor.enableIncremental')}
                      </label>
                      {state.incrementalEnabled && (
                        <div className="grid gap-3 md:grid-cols-2">
                          <Field label={t('editor.partialSql')}><textarea rows={3} spellCheck={false} value={state.partialSql} onChange={(e) => patch({ partialSql: e.target.value })} className={`${INPUT_CLS} font-mono text-xs`} /></Field>
                          <Field label={t('editor.mergeSql')}><textarea rows={3} spellCheck={false} value={state.mergeSql} onChange={(e) => patch({ mergeSql: e.target.value })} className={`${INPUT_CLS} font-mono text-xs`} /></Field>
                        </div>
                      )}
                    </div>

                    <div className="space-y-2">
                      <div className="flex items-center justify-between">
                        <span className="text-xs font-semibold text-text-secondary">{t('editor.namedInputsTitle')}</span>
                        <button type="button" disabled={state.namedInputs.length >= 8} onClick={() => patch({ namedInputs: [...state.namedInputs, { name: `aux_${state.namedInputs.length + 1}`, schema: { fields: [], metadata: {} } }] })} className={BTN_SECONDARY}><Plus className="h-3.5 w-3.5" />{t('editor.addNamedInput')}</button>
                      </div>
                      {state.namedInputs.map((ni, idx) => (
                        <div key={idx} className="space-y-2 rounded-lg border border-border-subtle bg-bg-inset/50 p-3">
                          <div className="flex items-center gap-2">
                            <input value={ni.name} onChange={(e) => patch({ namedInputs: state.namedInputs.map((x, i) => (i === idx ? { ...x, name: e.target.value } : x)) })} className={`${INPUT_CLS} max-w-xs font-mono text-xs`} />
                            <button type="button" onClick={() => patch({ namedInputs: state.namedInputs.filter((_, i) => i !== idx) })} className={`${BTN_GHOST} text-crimson-400`}><Trash2 className="h-3.5 w-3.5" /></button>
                          </div>
                          <SchemaBuilder schema={ni.schema} onChange={(schema) => patch({ namedInputs: state.namedInputs.map((x, i) => (i === idx ? { ...x, schema } : x)) })} />
                        </div>
                      ))}
                    </div>

                    <Field label={t('editor.finalSql')}><textarea rows={4} spellCheck={false} value={state.sql} onChange={(e) => patch({ sql: e.target.value })} className={`${INPUT_CLS} font-mono text-xs`} /></Field>
                  </div>
                )}
              </div>
            )}
          </Card>
        </div>
      )}
    </div>
  );
}
