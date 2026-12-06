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
});
