import { describe, expect, it } from 'vitest';
import type { OverviewResponse, Sink, Status } from '../api/types';
import { DICT } from '../i18n';
import {
  appendTelemetryPoint, buildPayloadFromEditor, bytesToHex, COMMON_ARROW_TYPES,
  computeIngestRate, editorStateFromPayload, fixDqlSourcePrefix, formatBytes,
  formatDurationMs, formatRate, initialEditorState, isDqlSourceValidForStream,
  isValidStreamName, needsDqlBackticks, parsePositiveNodeId, parseSchemaToRows, parseSha256Input,
  rowsToArrowSchema, validatePeerEndpoint, windowBudgetUtilization, type EditorState, type TelemetryPoint,
} from './core';

/** Deterministic seeded xorshift32 PRNG for reproducible property tests. */
function makeRng(seed = 0x9e3779b9) {
  let state = seed >>> 0;
  const nextU32 = () => {
    state ^= state << 13;
    state ^= state >>> 17;
    state ^= state << 5;
    return state >>> 0;
  };
  return {
    u32: nextU32,
    int: (min: number, max: number) => min + (nextU32() % (max - min + 1)),
    bool: () => (nextU32() & 1) === 1,
    pick: <T,>(arr: readonly T[]): T => arr[nextU32() % arr.length]!,
  };
}

const VALID_STREAM_CHARS = 'abcdefghijklmnopqrstuvwxyzABCDEFGHIJKLMNOPQRSTUVWXYZ0123456789._-';

function randomValidStreamName(rng: ReturnType<typeof makeRng>): string {
  for (;;) {
    const len = rng.int(1, 28);
    let out = '';
    for (let i = 0; i < len; i++) out += VALID_STREAM_CHARS[rng.int(0, VALID_STREAM_CHARS.length - 1)]!;
    if (out !== '.' && out !== '..') return out;
  }
}

function makeStatus(streamId: string, hw: number, walBytes: number, openWindows: number): Status {
  return {
    stream_id: streamId, max_state_bytes: 16 * 1024 * 1024,
    compute_blocked: [], compute_failures: [], delivery_failures: [], isolated_compute_count: 0,
    revision: 1, high_watermark: hw, raw_cursor: 0, compute_cursor: 0,
    raw_lag_bytes: 0, compute_lag_bytes: 0, wal_backlog_bytes: walBytes, pending_batches: 0,
    open_windows: openWindows, window_budget: { max_open_windows: 1024, max_input_bytes: 256 * 1024 * 1024 },
    window_usage: { input_bytes: 0, waiting_for_watermark: 0, oldest_watermark_wait_ms: 0, rejected_batches: 0 },
    shards: 4, parallelism: 2, compute_parallelism: 2, rescale_epoch: 0,
    raw_target_slots: 0, compute_target_slots: 0, state: 'active',
  };
}

function makeOverview(streams: Status[], clockMs = 1000): OverviewResponse {
  return {
    version: '0.3.0', restore_mode: false, storage_configured: true, backend: 'native',
    clock_ms: clockMs, demand: { raw: 0, compute: 0, warm_slots: 0, warm_target: 0 }, streams,
  };
}

describe('Property Tests — Bug-to-Property & Implicit Invariants', () => {
  it('counts telemetry for streams named after object prototype properties', () => {
    const previous = makeOverview([makeStatus('__proto__', 6, 0, 0), makeStatus('constructor', 2, 0, 0)]);
    const current = makeOverview([makeStatus('__proto__', 18, 0, 0), makeStatus('constructor', 6, 0, 0)]);
    const history = appendTelemetryPoint(appendTelemetryPoint([], previous, 1000), current, 3000);
    expect(computeIngestRate(history, '__proto__')).toBe(6);
    expect(computeIngestRate(history)).toBe(8);
  });
  it('P-F1: parseSha256Input <-> bytesToHex / JSON array roundtrip (500 trials)', () => {
    const rng = makeRng(0x1111);
    for (let t = 0; t < 500; t++) {
      const bytes = Array.from({ length: 32 }, () => rng.int(0, 255));
      const hex = bytesToHex(bytes);
      expect(hex).toHaveLength(64);
      expect(parseSha256Input(hex)).toEqual(bytes);
      expect(parseSha256Input(`0x${hex.toUpperCase()}`)).toEqual(bytes);
      expect(parseSha256Input(JSON.stringify(bytes))).toEqual(bytes);
      // Decorated hex with colons/spaces still parses identically
      const colonHex = hex.match(/../g)!.join(':');
      expect(parseSha256Input(colonHex)).toEqual(bytes);
    }
    // Reject invalid lengths, non-hex, out-of-range integers, floats
    expect(parseSha256Input('')).toBeNull();
    expect(parseSha256Input('deadbeef')).toBeNull();
    expect(parseSha256Input('z'.repeat(64))).toBeNull();
    expect(parseSha256Input(JSON.stringify(Array(31).fill(0)))).toBeNull();
    expect(parseSha256Input(JSON.stringify(Array(33).fill(0)))).toBeNull();
    expect(parseSha256Input(JSON.stringify([...Array(31).fill(0), 256]))).toBeNull();
    expect(parseSha256Input(JSON.stringify([...Array(31).fill(0), -1]))).toBeNull();
    expect(parseSha256Input(JSON.stringify([...Array(31).fill(0), 1.5]))).toBeNull();
  });

  it('P-F2: Arrow schema parse <-> serialize preserves primitive and complex types (300 trials)', () => {
    const rng = makeRng(0x2222);
    const complexTypes = [
      { Timestamp: ['Millisecond', 'UTC'] },
      { Decimal128: [18, 2] },
      { FixedSizeBinary: 16 },
      { List: { name: 'item', data_type: 'Int64', nullable: true } },
    ];
    for (let t = 0; t < 300; t++) {
      const count = rng.int(0, 8);
      const fields = Array.from({ length: count }, (_, idx) => ({
        name: `f_${idx}_${rng.int(0, 99)}`,
        data_type: rng.bool() ? rng.pick(COMMON_ARROW_TYPES) : rng.pick(complexTypes),
        nullable: rng.bool(),
        dict_id: 0,
        dict_is_ordered: false,
        metadata: {},
      }));
      const schema = { fields, metadata: {} };
      const rows = parseSchemaToRows(schema);
      expect(rows).not.toBeNull();
      const roundtrip = rowsToArrowSchema(rows!);
      expect(roundtrip).toEqual(schema);
    }
    expect(parseSchemaToRows({ fields: 'invalid' })).toBeNull();
    expect(parseSchemaToRows({ fields: [{ data_type: 'Int64' }] })).toBeNull();
  });

  it('P-F3 (Counterexample #5 / I8): Lossless exact-byte Pipeline Editor roundtrip + SQL/DQL mutual exclusion (500 trials)', () => {
    const rng = makeRng(0x3333);
    const randSink = (allowStream: boolean): Sink => {
      const kinds: Sink['type'][] = allowStream ? ['object', 'http', 'inbox', 'stream'] : ['object', 'http', 'inbox'];
      const kind = rng.pick(kinds);
      if (kind === 'object') return { type: 'object', prefix: `p_${rng.int(1, 999)}` };
      if (kind === 'http') return { type: 'http', url: `https://h${rng.int(1, 99)}.example/in` };
      if (kind === 'inbox') return { type: 'inbox', name: `box_${rng.int(1, 99)}` };
      return { type: 'stream', stream: `dst_${rng.int(1, 99)}`, input: `in_${rng.int(1, 9)}` };
    };

    for (let t = 0; t < 500; t++) {
      const shards = rng.int(1, 1024);
      const parallelism = rng.int(1, shards);
      const rawEnabled = rng.bool();
      const computeEnabled = rawEnabled ? rng.bool() : true;
      const queryMode = rng.bool() ? 'sql' : 'dql';
      // Deliberately generate NON-MiB-aligned byte budgets (previously silently corrupted by Math.round(bytes/MiB))
      const maxStateBytes = rng.int(1, 64 * 1024 * 1024);
      const maxWindowInputBytes = rng.int(1, 512 * 1024 * 1024);
      const maxBacklogBytes = rng.int(1024, 1024 * 1024 * 1024);

      const state: EditorState = {
        ...initialEditorState(),
        shards,
        parallelism,
        autoscale: rng.bool(),
        idleSuspendMs: rng.bool() ? String(rng.int(1000, 600_000)) : '',
        maxBacklogBytes,
        maxStateBytes,
        maxOpenWindows: rng.int(1, 4096),
        maxWindowInputBytes,
        rawEnabled,
        rawSink: randSink(true),
        computeEnabled,
        queryMode,
        computeSink: randSink(false),
        windowMs: rng.bool() ? String(rng.int(100, 86_400_000)) : '',
        eventTime: rng.bool(),
        globalWindow: rng.bool(),
        stages: queryMode === 'sql' && rng.bool() ? [{ name: 's1', sql: 'SELECT * FROM input' }] : [],
        incrementalEnabled: queryMode === 'sql' && rng.bool(),
        partialSql: 'SELECT count(*) AS c FROM input',
        mergeSql: 'SELECT sum(c) AS c FROM input',
        namedInputs: queryMode === 'sql' && rng.bool() ? [{ name: 'aux', schema: { fields: [], metadata: {} } }] : [],
      };

      const payload1 = buildPayloadFromEditor(state);
      const restored = editorStateFromPayload(payload1, 'logs');
      const payload2 = buildPayloadFromEditor(restored);

      // Exact lossless roundtrip — including non-MiB-aligned max_state_bytes and max_input_bytes!
      expect(payload2).toEqual(payload1);
      expect(restored.maxStateBytes).toBe(maxStateBytes);
      expect(restored.maxWindowInputBytes).toBe(maxWindowInputBytes);

      // Mutual exclusion: sql XOR dql when compute is present; DQL never leaks stages/incremental/inputs
      const c = payload1.compute as Record<string, unknown> | null;
      if (c) {
        expect(('sql' in c) !== ('dql' in c)).toBe(true);
        if ('dql' in c) {
          expect('stages' in c).toBe(false);
          expect('incremental' in c).toBe(false);
          expect('inputs' in c).toBe(false);
        }
      }
    }
  });

  it('P-F4 (Counterexample #3 / I9): DQL source quoting matches MySqlDialect rules across 1,000 random streams', () => {
    const rng = makeRng(0x4444);
    const tricky = ['access-logs', 'prod.orders', '123metrics', 'frontend.js', 'a-b.c_1', 'plain_ok', '_leading'];
    for (let t = 0; t < 1000; t++) {
      const stream = t < tricky.length ? tricky[t]! : randomValidStreamName(rng);
      expect(isValidStreamName(stream)).toBe(true);

      const plainDql = `L::${stream}:(count(*) AS events)`;
      const quotedDql = `L::\`${stream}\`:(count(*) AS events)`;

      // Backticked form is always valid for matching stream
      expect(isDqlSourceValidForStream(quotedDql, stream)).toBe(true);
      // Unquoted form is valid IFF the stream needs no backticks (no '-', '.', or leading digit)
      expect(isDqlSourceValidForStream(plainDql, stream)).toBe(!needsDqlBackticks(stream));

      // Auto-fix turns any mismatched/unquoted prefix into a valid DQL query and is idempotent
      const broken = rng.bool() ? `L::wrong_stream:(count(*) AS n) {x > 1}` : plainDql;
      const fixed = fixDqlSourcePrefix(broken, stream);
      expect(isDqlSourceValidForStream(fixed, stream)).toBe(true);
      expect(fixDqlSourcePrefix(fixed, stream)).toBe(fixed);
    }
  });

  it('P-F5 (Counterexample #6 / I10): Telemetry ring buffer bounded, strictly monotonic even under clock step-back, finite rates (300 trials)', () => {
    const rng = makeRng(0x5555);
    for (let trial = 0; trial < 300; trial++) {
      const max = rng.int(2, 30);
      let history: TelemetryPoint[] = [];
      let ts = 1_700_000_000_000;
      let hw = 100;

      const steps = rng.int(5, 60);
      for (let i = 0; i < steps; i++) {
        // Inject clock step-backs, equal timestamps, and normal forward ticks
        const deltaTs = rng.int(-5000, 10_000);
        ts += deltaTs;
        // Inject high_watermark resets (e.g. stream recreation) as well as normal growth
        hw = rng.bool() ? hw + rng.int(0, 5000) : Math.max(0, hw - rng.int(0, 500));
        const ov = makeOverview([makeStatus('s1', hw, rng.int(0, 10_000_000), rng.int(0, 50))], ts);
        history = appendTelemetryPoint(history, ov, ts, max);

        expect(history.length).toBeLessThanOrEqual(max);
        for (let k = 1; k < history.length; k++) {
          expect(history[k]!.ts).toBeGreaterThan(history[k - 1]!.ts);
        }
        const clusterRate = computeIngestRate(history);
        const streamRate = computeIngestRate(history, 's1');
        for (const r of [clusterRate, streamRate]) {
          if (r !== null) {
            expect(Number.isFinite(r)).toBe(true);
            expect(r).toBeGreaterThanOrEqual(0);
          }
        }
      }
    }

    // Formatters never emit NaN/Infinity on adversarial numeric inputs
    for (const v of [NaN, Infinity, -Infinity, -100, -0, 0, 1, 1e18]) {
      expect(formatBytes(v)).not.toMatch(/NaN|Infinity/);
      expect(formatDurationMs(v)).not.toMatch(/NaN|Infinity/);
      expect(formatRate(v)).not.toMatch(/NaN|Infinity/);
    }
    expect(windowBudgetUtilization(10, 0, 100, 0)).toBe(0);
  });

  it('P-F6 (Invariant I12): i18n DICT has non-empty zh/en entries with identical {placeholder} sets', () => {
    const placeholders = (s: string) => [...new Set([...s.matchAll(/\{([a-zA-Z0-9_]+)\}/g)].map((m) => m[1]!))].sort();
    for (const [key, [zh, en]] of Object.entries(DICT)) {
      expect(zh.trim().length, `empty zh for ${key}`).toBeGreaterThan(0);
      expect(en.trim().length, `empty en for ${key}`).toBeGreaterThan(0);
      expect(placeholders(zh), `placeholder mismatch on ${key}`).toEqual(placeholders(en));
    }
  });

  it('P-F7: isValidStreamName matches Rust valid_name boundary rules', () => {
    expect(isValidStreamName('')).toBe(false);
    expect(isValidStreamName('.')).toBe(false);
    expect(isValidStreamName('..')).toBe(false);
    expect(isValidStreamName('a'.repeat(128))).toBe(true);
    expect(isValidStreamName('a'.repeat(129))).toBe(false);
    expect(isValidStreamName('frontend.js')).toBe(true);
    expect(isValidStreamName('a/b')).toBe(false);
    expect(isValidStreamName('a\\b')).toBe(false);
    expect(isValidStreamName('a b')).toBe(false);
    expect(isValidStreamName('a\0b')).toBe(false);
  });

  it('P-F8 (CE-12 / Invariant I20): parsePositiveNodeId & validatePeerEndpoint match Rust backend rules (300 trials)', () => {
    const rng = makeRng(0xF808);
    for (let i = 0; i < 150; i++) {
      const id = rng.int(1, 10_000_000);
      expect(parsePositiveNodeId(String(id))).toBe(id);
      expect(parsePositiveNodeId(`  ${id}  `)).toBe(id);
      expect(parsePositiveNodeId(`0${id}`)).toBeNull();
    }
    for (const bad of ['', '0', '-1', '1.5', '1e3', '9007199254740993', 'abc']) {
      expect(parsePositiveNodeId(bad)).toBeNull();
    }
    for (let i = 0; i < 150; i++) {
      const proto = rng.bool() ? 'http' : 'https';
      const port = rng.int(1024, 65535);
      const host = rng.bool() ? `node-${i}.internal` : '[::1]';
      const origin = `${proto}://${host}:${port}`;
      expect(validatePeerEndpoint(origin)).toBe(origin);
      expect(validatePeerEndpoint(`${origin}/`)).toBe(origin);
      expect(validatePeerEndpoint(`${proto}://user:pass@${host}:${port}`)).toBeNull();
      expect(validatePeerEndpoint(`${proto}://${host}:${port}/extra`)).toBeNull();
      expect(validatePeerEndpoint(`${proto}://${host}:${port}?k=v`)).toBeNull();
      expect(validatePeerEndpoint(`${proto}://${host}:${port}#hash`)).toBeNull();
    }
    for (const bad of ['', 'ftp://127.0.0.1:8080', 'http://127.0.0.1:99999', 'http://:8080', 'http://a b:8080']) {
      expect(validatePeerEndpoint(bad)).toBeNull();
    }
  });
});
