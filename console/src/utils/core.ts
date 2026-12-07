import {
  DEFAULT_BACKLOG_BYTES,
  DEFAULT_STATE_BYTES,
  DEFAULT_WINDOW_BUDGET,
  type ArrowField,
  type ArrowSchema,
  type ComputeTarget,
  type OverviewResponse,
  type Pipeline,
  type Sink,
  type SqlStage,
} from '../api/types';

/* ── Formatting & Parsing ─────────────────────────────────────────────── */

export function formatBytes(bytes: number): string {
  if (!Number.isFinite(bytes) || bytes <= 0) return '0 B';
  const units = ['B', 'KiB', 'MiB', 'GiB', 'TiB'];
  const exp = Math.min(Math.floor(Math.log(bytes) / Math.log(1024)), units.length - 1);
  const val = bytes / 1024 ** exp;
  return `${val >= 100 || exp === 0 ? val.toFixed(0) : val.toFixed(val >= 10 ? 1 : 2)} ${units[exp]}`;
}

export const formatNumber = (n: number) => new Intl.NumberFormat().format(n);

export function formatDurationMs(ms: number): string {
  if (!Number.isFinite(ms) || ms <= 0) return '0 ms';
  if (ms < 1000) return `${Math.round(ms)} ms`;
  const s = ms / 1000;
  if (s < 60) return `${s.toFixed(s >= 10 ? 1 : 2)} s`;
  const m = Math.floor(s / 60);
  const rs = Math.round(s % 60);
  if (m < 60) return rs > 0 ? `${m}m ${rs}s` : `${m}m`;
  const h = Math.floor(m / 60);
  const rm = m % 60;
  return rm > 0 ? `${h}h ${rm}m` : `${h}h`;
}

export function formatTimestamp(ms: number | null | undefined): string {
  if (ms == null || ms <= 0) return '—';
  try {
    return new Date(ms).toLocaleString(undefined, {
      year: 'numeric', month: '2-digit', day: '2-digit',
      hour: '2-digit', minute: '2-digit', second: '2-digit', hour12: false,
    });
  } catch {
    return String(ms);
  }
}

export const formatTarget = (t: ComputeTarget) => ('Batch' in t ? `Batch #${t.Batch}` : `Window ${t.Window}`);

export function formatSinkSummary(sink: Sink | null | undefined): string {
  if (!sink) return '—';
  if (sink.type === 'object') return `object://${sink.prefix}`;
  if (sink.type === 'http') return sink.url;
  if (sink.type === 'inbox') return `inbox://${sink.name}`;
  return `stream://${sink.stream} (${sink.input})`;
}

export const defaultSink = (type: Sink['type']): Sink =>
  type === 'object' ? { type, prefix: 'raw' }
    : type === 'http' ? { type, url: 'https://receiver.example/ingest' }
      : type === 'inbox' ? { type, name: 'results' }
        : { type, stream: 'target_stream', input: 'labels' };

export const bytesToHex = (bytes: number[]) =>
  bytes.map((b) => (b & 0xff).toString(16).padStart(2, '0')).join('');

export function parseSha256Input(input: string): number[] | null {
  const s = input.trim();
  if (!s) return null;
  if (s.startsWith('[')) {
    try {
      const p: unknown = JSON.parse(s);
      if (Array.isArray(p) && p.length === 32 && p.every((n) => typeof n === 'number' && Number.isInteger(n) && n >= 0 && n <= 255)) {
        return p as number[];
      }
    } catch { /* invalid JSON */ }
    return null;
  }
  const hex = s.replace(/^0x/i, '').replace(/[\s:_-]/g, '');
  if (!/^[0-9a-fA-F]{64}$/.test(hex)) return null;
  return Array.from({ length: 32 }, (_, i) => Number.parseInt(hex.slice(i * 2, i * 2 + 2), 16));
}

export const isValidStreamName = (name: string) =>
  name.length > 0 && name.length <= 128 && name !== '.' && name !== '..' && /^[A-Za-z0-9._-]+$/.test(name);

export const windowBudgetUtilization = (open: number, maxOpen: number, bytes: number, maxBytes: number) =>
  Math.max(maxOpen > 0 ? open / maxOpen : 0, maxBytes > 0 ? bytes / maxBytes : 0);

/* ── DQL Identifier Helpers (aligned with src/dql.rs MySqlDialect) ────── */

export const needsDqlBackticks = (stream: string) => !/^[A-Za-z_][A-Za-z0-9_]*$/.test(stream);
export const formatDqlStreamIdent = (stream: string) => (needsDqlBackticks(stream) ? `\`${stream}\`` : stream);

export function isDqlSourceValidForStream(dql: string, stream: string): boolean {
  const trimmed = dql.trim();
  const quoted = trimmed.match(/^L::`([^`]+)`\s*:/);
  if (quoted) return quoted[1] === stream;
  const plain = trimmed.match(/^L::([A-Za-z_][A-Za-z0-9_]*)\s*:/);
  if (plain) return !needsDqlBackticks(stream) && plain[1] === stream;
  return false;
}

export function fixDqlSourcePrefix(dql: string, stream: string): string {
  const target = formatDqlStreamIdent(stream);
  return dql.replace(/^(\s*)L::(?:`[^`]+`|[^\s:]+)(\s*:)/, `$1L::${target}$2`);
}

/* ── Arrow Schema Helpers ─────────────────────────────────────────────── */

export const COMMON_ARROW_TYPES = ['Utf8', 'Int64', 'Int32', 'Float64', 'Float32', 'Boolean', 'UInt64', 'UInt32', 'LargeUtf8', 'Date32', 'Date64'] as const;
export interface SchemaFieldRow { name: string; dataType: string; isComplexType: boolean; nullable: boolean }

export function parseSchemaToRows(schema: Record<string, unknown> | undefined): SchemaFieldRow[] | null {
  if (!schema || typeof schema !== 'object') return [];
  const fields = (schema as { fields?: unknown }).fields;
  if (!Array.isArray(fields)) return null;
  const rows: SchemaFieldRow[] = [];
  for (const item of fields) {
    if (!item || typeof item !== 'object') return null;
    const f = item as Partial<ArrowField>;
    if (typeof f.name !== 'string') return null;
    const isStr = typeof f.data_type === 'string';
    rows.push({
      name: f.name,
      dataType: isStr ? (f.data_type as string) : JSON.stringify(f.data_type ?? 'Utf8'),
      isComplexType: !isStr,
      nullable: Boolean(f.nullable),
    });
  }
  return rows;
}

export function rowsToArrowSchema(rows: SchemaFieldRow[]): ArrowSchema {
  return {
    fields: rows.map((r) => {
      let data_type: unknown = r.dataType;
      if (r.isComplexType) {
        try { data_type = JSON.parse(r.dataType); } catch { /* keep text */ }
      }
      return { name: r.name, data_type, nullable: r.nullable, dict_id: 0, dict_is_ordered: false, metadata: {} };
    }),
    metadata: {},
  };
}

export const formatArrowDataType = (dt: unknown) => (typeof dt === 'string' ? dt : JSON.stringify(dt));

/* ── Telemetry Ring Buffer & Live Ingest Rate ─────────────────────────── */

export interface TelemetryPoint {
  ts: number;
  walBacklogBytes: number;
  openWindows: number;
  streams: Record<string, { highWatermark: number; walBacklogBytes: number }>;
}

export function createTelemetryPoint(ov: OverviewResponse, ts = Date.now()): TelemetryPoint {
  let walBacklogBytes = 0;
  let openWindows = 0;
  const streams: TelemetryPoint['streams'] = Object.create(null);
  for (const s of ov.streams) {
    walBacklogBytes += s.wal_backlog_bytes;
    openWindows += s.open_windows;
    streams[s.stream_id] = { highWatermark: s.high_watermark, walBacklogBytes: s.wal_backlog_bytes };
  }
  return { ts, walBacklogBytes, openWindows, streams };
}

export function appendTelemetryPoint(history: TelemetryPoint[], ov: OverviewResponse, ts = Date.now(), max = 30): TelemetryPoint[] {
  const last = history[history.length - 1];
  // Guarantee strictly non-decreasing timestamps even under clock step-back.
  if (last && ts <= last.ts) {
    return [...history.slice(0, -1), createTelemetryPoint(ov, last.ts)];
  }
  const next = [...history, createTelemetryPoint(ov, ts)];
  return next.length > max ? next.slice(next.length - max) : next;
}

export function computeIngestRate(history: TelemetryPoint[], streamId?: string): number | null {
  if (history.length < 2) return null;
  const prev = history[history.length - 2]!;
  const curr = history[history.length - 1]!;
  const dt = (curr.ts - prev.ts) / 1000;
  if (!Number.isFinite(dt) || dt <= 0.1) return null;
  if (streamId) {
    const a = prev.streams[streamId];
    const b = curr.streams[streamId];
    if (!a || !b) return null;
    return Math.max(0, b.highWatermark - a.highWatermark) / dt;
  }
  let delta = 0;
  for (const [id, b] of Object.entries(curr.streams)) {
    const a = prev.streams[id];
    if (a) delta += Math.max(0, b.highWatermark - a.highWatermark);
  }
  return delta / dt;
}

export const formatRate = (rate: number | null) =>
  rate === null || !Number.isFinite(rate) ? '—'
    : rate === 0 ? '0 rec/s'
      : rate < 10 ? `${rate.toFixed(1)} rec/s`
        : rate < 1000 ? `${Math.round(rate)} rec/s`
          : `${(rate / 1000).toFixed(1)}k rec/s`;

/* ── Lossless Pipeline Editor Adapter & Templates ─────────────────────── */

export interface EditorState {
  shards: number;
  parallelism: number;
  autoscale: boolean;
  idleSuspendMs: string;
  maxBacklogBytes: number;
  maxStateBytes: number;
  maxOpenWindows: number;
  maxWindowInputBytes: number;
  rawEnabled: boolean;
  rawSink: Sink;
  computeEnabled: boolean;
  queryMode: 'sql' | 'dql';
  computeSink: Sink;
  schema: Record<string, unknown>;
  sql: string;
  dql: string;
  windowMs: string;
  eventTime: boolean;
  globalWindow: boolean;
  stages: SqlStage[];
  incrementalEnabled: boolean;
  partialSql: string;
  mergeSql: string;
  namedInputs: { name: string; schema: Record<string, unknown> }[];
}

export const initialEditorState = (): EditorState => ({
  shards: 4, parallelism: 2, autoscale: false, idleSuspendMs: '',
  maxBacklogBytes: DEFAULT_BACKLOG_BYTES, maxStateBytes: DEFAULT_STATE_BYTES,
  maxOpenWindows: DEFAULT_WINDOW_BUDGET.max_open_windows, maxWindowInputBytes: DEFAULT_WINDOW_BUDGET.max_input_bytes,
  rawEnabled: true, rawSink: { type: 'object', prefix: 'raw' },
  computeEnabled: true, queryMode: 'sql', computeSink: { type: 'object', prefix: 'aggregates' },
  schema: rowsToArrowSchema([{ name: 'value', dataType: 'Int64', isComplexType: false, nullable: false }]) as unknown as Record<string, unknown>,
  sql: 'SELECT count(*) AS events, sum(value) AS total FROM input',
  dql: 'L::logs:(count(*) AS events, sum(value) AS total)',
  windowMs: '', eventTime: false, globalWindow: false, stages: [],
  incrementalEnabled: false, partialSql: '', mergeSql: '', namedInputs: [],
});

export function buildPayloadFromEditor(s: EditorState): Record<string, unknown> {
  const payload: Record<string, unknown> = {
    shards: s.shards,
    parallelism: s.parallelism,
    max_backlog_bytes: s.maxBacklogBytes,
    max_state_bytes: s.maxStateBytes,
    raw: s.rawEnabled ? s.rawSink : null,
  };
  if (s.autoscale) payload.autoscale = true;
  if (s.idleSuspendMs.trim()) payload.idle_suspend_ms = Number(s.idleSuspendMs.trim());
  if (s.maxOpenWindows !== DEFAULT_WINDOW_BUDGET.max_open_windows || s.maxWindowInputBytes !== DEFAULT_WINDOW_BUDGET.max_input_bytes) {
    payload.window_budget = { max_open_windows: s.maxOpenWindows, max_input_bytes: s.maxWindowInputBytes };
  }
  if (!s.computeEnabled) {
    payload.compute = null;
    return payload;
  }
  const compute: Record<string, unknown> = { sink: s.computeSink, schema: s.schema };
  if (s.windowMs.trim()) compute.window_ms = Number(s.windowMs.trim());
  if (s.eventTime) compute.event_time = true;
  if (s.globalWindow) compute.global_window = true;
  if (s.queryMode === 'dql') {
    compute.dql = s.dql;
  } else {
    compute.sql = s.sql;
    if (s.stages.length > 0) compute.stages = s.stages;
    if (s.incrementalEnabled) compute.incremental = { partial_sql: s.partialSql, merge_sql: s.mergeSql };
    const inputs = Object.fromEntries(s.namedInputs.filter((x) => x.name.trim()).map((x) => [x.name.trim(), x.schema]));
    if (Object.keys(inputs).length > 0) compute.inputs = inputs;
  }
  payload.compute = compute;
  return payload;
}

export function editorStateFromPayload(raw: Record<string, unknown>, fallbackStream = 'logs'): EditorState {
  const p = raw as Partial<Pipeline> & { compute?: (NonNullable<Pipeline['compute']> & { dql?: string }) | null };
  const c = p.compute ?? null;
  const hasDql = typeof c?.dql === 'string';
  return {
    shards: typeof p.shards === 'number' ? p.shards : 4,
    parallelism: typeof p.parallelism === 'number' ? p.parallelism : 1,
    autoscale: Boolean(p.autoscale),
    idleSuspendMs: p.idle_suspend_ms != null ? String(p.idle_suspend_ms) : '',
    maxBacklogBytes: typeof p.max_backlog_bytes === 'number' ? p.max_backlog_bytes : DEFAULT_BACKLOG_BYTES,
    maxStateBytes: typeof p.max_state_bytes === 'number' ? p.max_state_bytes : DEFAULT_STATE_BYTES,
    maxOpenWindows: p.window_budget?.max_open_windows ?? DEFAULT_WINDOW_BUDGET.max_open_windows,
    maxWindowInputBytes: p.window_budget?.max_input_bytes ?? DEFAULT_WINDOW_BUDGET.max_input_bytes,
    rawEnabled: p.raw != null,
    rawSink: p.raw ?? defaultSink('object'),
    computeEnabled: c != null,
    queryMode: hasDql ? 'dql' : 'sql',
    computeSink: c?.sink ?? { type: 'object', prefix: 'aggregates' },
    schema: (c?.schema as Record<string, unknown>) ?? { fields: [], metadata: {} },
    sql: c?.sql ?? 'SELECT * FROM input',
    dql: c?.dql ?? `L::${formatDqlStreamIdent(fallbackStream)}:(count(*) AS events)`,
    windowMs: c?.window_ms != null ? String(c.window_ms) : '',
    eventTime: Boolean(c?.event_time),
    globalWindow: Boolean(c?.global_window),
    stages: c?.stages ?? [],
    incrementalEnabled: c?.incremental != null,
    partialSql: c?.incremental?.partial_sql ?? '',
    mergeSql: c?.incremental?.merge_sql ?? '',
    namedInputs: c?.inputs ? Object.entries(c.inputs).map(([name, schema]) => ({ name, schema })) : [],
  };
}

export const PIPELINE_TEMPLATES: { id: string; labelKey: string; streamName: string; payload: Record<string, unknown> }[] = [
  {
    id: 'microbatch-sql', labelKey: 'template.microbatchSql', streamName: 'logs',
    payload: {
      shards: 4, parallelism: 2, raw: { type: 'object', prefix: 'raw' },
      compute: {
        sink: { type: 'object', prefix: 'aggregates' },
        schema: rowsToArrowSchema([{ name: 'value', dataType: 'Int64', isComplexType: false, nullable: false }]),
        sql: 'SELECT count(*) AS events, sum(value) AS total FROM input',
      },
    },
  },
  {
    id: 'event-time-dql', labelKey: 'template.eventTimeDql', streamName: 'dql_logs',
    payload: {
      shards: 1, parallelism: 1, raw: { type: 'object', prefix: 'raw' },
      compute: {
        sink: { type: 'object', prefix: 'aggregates' }, window_ms: 60000, event_time: true,
        schema: rowsToArrowSchema([
          { name: 'service', dataType: 'Utf8', isComplexType: false, nullable: false },
          { name: 'status', dataType: 'Int64', isComplexType: false, nullable: false },
          { name: 'latency_ms', dataType: 'Int64', isComplexType: false, nullable: true },
        ]),
        dql: 'L::dql_logs:(count(*) AS errors, avg(latency_ms) AS avg_ms) {status >= 500} BY service',
      },
    },
  },
  {
    id: 'incremental-window', labelKey: 'template.incrementalWindow', streamName: 'metrics',
    payload: {
      shards: 4, parallelism: 2, autoscale: true, idle_suspend_ms: 90000, max_state_bytes: DEFAULT_STATE_BYTES,
      raw: { type: 'object', prefix: 'raw' },
      compute: {
        sink: { type: 'object', prefix: 'metrics_agg' }, window_ms: 60000,
        schema: rowsToArrowSchema([{ name: 'value', dataType: 'Int64', isComplexType: false, nullable: false }]),
        stages: [{ name: 'positive', sql: 'SELECT * FROM input WHERE value > 0' }],
        incremental: {
          partial_sql: 'SELECT count(*) AS events, sum(value) AS total FROM positive',
          merge_sql: 'SELECT sum(events) AS events, sum(total) AS total FROM input',
        },
        sql: 'SELECT events, total, CAST(total AS DOUBLE) / events AS avg_value FROM input',
      },
    },
  },
  {
    id: 'raw-only-inbox', labelKey: 'template.rawOnlyInbox', streamName: 'audit_events',
    payload: { shards: 2, parallelism: 2, raw: { type: 'inbox', name: 'audit' }, compute: null },
  },
];

/** Matches Rust `NodeId` (> 0 safe integer without leading zeros or precision loss). */
export function parsePositiveNodeId(raw: string): number | null {
  const s = raw.trim();
  if (!/^[1-9]\d*$/.test(s)) return null;
  const n = Number(s);
  return Number.isSafeInteger(n) && n > 0 && String(n) === s ? n : null;
}

/** Matches Rust `validate_peer_endpoint`: origin-only http(s) endpoint without credentials/path/query/fragment. */
export function validatePeerEndpoint(raw: string): string | null {
  const trimmed = raw.trim();
  if (!trimmed || /\s/.test(trimmed)) return null;
  try {
    const u = new URL(trimmed);
    if (
      (u.protocol !== 'http:' && u.protocol !== 'https:') ||
      !u.hostname ||
      u.username !== '' ||
      u.password !== '' ||
      (u.pathname !== '' && u.pathname !== '/') ||
      u.search !== '' ||
      u.hash !== ''
    ) {
      return null;
    }
    return u.origin;
  } catch {
    return null;
  }
}
