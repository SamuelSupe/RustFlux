import { afterEach, describe, expect, it, vi } from 'vitest';
import { ApiError, RustFluxClient } from './client';

describe('RustFluxClient', () => {
  afterEach(() => {
    vi.unstubAllGlobals();
  });

  it('sends bearer authorization, caches ETag, and handles 304 Not Modified', async () => {
    const fetchMock = vi
      .fn()
      .mockResolvedValueOnce(
        new Response(JSON.stringify({ version: '0.3.0', streams: [] }), {
          status: 200,
          headers: { 'Content-Type': 'application/json', ETag: '"abc123"' },
        }),
      )
      .mockResolvedValueOnce(new Response(null, { status: 304, headers: { ETag: '"abc123"' } }));
    vi.stubGlobal('fetch', fetchMock);

    const client = new RustFluxClient({ baseUrl: 'http://localhost:8080/', token: 'secret-token' });
    const first = await client.getOverview();
    expect(first.notModified).toBe(false);
    expect(first.data.version).toBe('0.3.0');
    expect(fetchMock).toHaveBeenNthCalledWith(
      1,
      'http://localhost:8080/v1/overview',
      expect.objectContaining({ method: 'GET', headers: { Authorization: 'Bearer secret-token' } }),
    );

    const second = await client.getOverview(undefined, true);
    expect(second.notModified).toBe(true);
    expect(second.data).toBe(first.data);
    expect(fetchMock).toHaveBeenNthCalledWith(
      2,
      'http://localhost:8080/v1/overview',
      expect.objectContaining({
        method: 'GET',
        headers: {
          Authorization: 'Bearer secret-token',
          'Cache-Control': 'no-cache',
          'If-None-Match': '"abc123"',
        },
      }),
    );
  });

  it('invokes onUnauthorized on HTTP 401', async () => {
    const onUnauthorized = vi.fn();
    vi.stubGlobal('fetch', vi.fn().mockResolvedValue(new Response('', { status: 401 })));

    const client = new RustFluxClient({ baseUrl: '', token: 'bad', onUnauthorized });
    await expect(client.getOverview()).rejects.toMatchObject({ status: 401 });
    expect(onUnauthorized).toHaveBeenCalledTimes(1);
  });

  it('extracts JSON error messages, Retry-After header, and handles 204 No Content', async () => {
    vi.stubGlobal(
      'fetch',
      vi
        .fn()
        .mockResolvedValueOnce(
          new Response(JSON.stringify({ error: 'open window budget reached' }), {
            status: 429,
            headers: { 'Retry-After': '1' },
          }),
        )
        .mockResolvedValueOnce(new Response(null, { status: 204 })),
    );

    const client = new RustFluxClient({ baseUrl: '', token: 'admin' });
    await expect(client.advanceWatermark('logs', 1000)).rejects.toEqual(
      new ApiError(429, 'open window budget reached', '1'),
    );
    await expect(client.advanceWatermark('logs', 1000)).resolves.toBeUndefined();
  });

  it('calls native cluster administration endpoints with expected payloads', async () => {
    const fetchMock = vi
      .fn()
      .mockResolvedValueOnce(
        new Response(JSON.stringify({ backend: 'native', clock_ms: 100, native: null }), {
          status: 200,
          headers: { 'Content-Type': 'application/json' },
        }),
      )
      .mockResolvedValueOnce(
        new Response(JSON.stringify({ previous_leader_id: 1, new_leader_id: 2 }), {
          status: 200,
          headers: { 'Content-Type': 'application/json' },
        }),
      )
      .mockResolvedValueOnce(
        new Response(JSON.stringify({ last_included_index: 50, last_included_term: 2, size: 1024 }), {
          status: 200,
          headers: { 'Content-Type': 'application/json' },
        }),
      )
      .mockResolvedValueOnce(
        new Response(JSON.stringify({ membership: { config_index: 51, voters: { '1': 'http://n1:8080' }, learners: { '4': 'http://n4:8080' } } }), {
          status: 200,
          headers: { 'Content-Type': 'application/json' },
        }),
      );
    vi.stubGlobal('fetch', fetchMock);

    const client = new RustFluxClient({ baseUrl: 'http://localhost:8080', token: 'admin' });
    const cluster = await client.getCluster();
    expect(cluster.backend).toBe('native');

    const xfer = await client.transferLeader(2);
    expect(xfer.new_leader_id).toBe(2);
    expect(fetchMock).toHaveBeenNthCalledWith(
      2,
      'http://localhost:8080/v1/cluster/transfer-leader',
      expect.objectContaining({ method: 'POST', body: JSON.stringify({ target_node_id: 2 }) }),
    );

    const snap = await client.triggerSnapshot();
    expect(snap.last_included_index).toBe(50);

    const mem = await client.changeClusterMember({ op: 'add_learner', node_id: 4, url: 'http://n4:8080' });
    expect(mem.membership.config_index).toBe(51);
  });
});
