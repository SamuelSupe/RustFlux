import type {
  ClusterMembershipResult,
  ClusterSnapshotResult,
  ClusterStatusView,
  ClusterTransferResult,
  ComputeRecovery,
  ConfChange,
  DeliveryReroute,
  Isolation,
  Lane,
  OverviewResponse,
  PipelineView,
  Status,
  ValidatePipelineResponse,
} from './types';

export class ApiError extends Error {
  status: number;
  retryAfter?: string;
  constructor(status: number, message: string, retryAfter?: string) {
    super(message);
    this.name = 'ApiError';
    this.status = status;
    this.retryAfter = retryAfter;
  }
}

async function parseError(res: Response): Promise<string> {
  const text = await res.text().catch(() => '');
  if (!text) return `${res.status} ${res.statusText || 'Request failed'}`;
  try {
    const parsed = JSON.parse(text) as { error?: unknown };
    if (typeof parsed.error === 'string' && parsed.error.length > 0) return parsed.error;
  } catch { /* plain text */ }
  return text.slice(0, 400);
}

const enc = encodeURIComponent;

export class RustFluxClient {
  private readonly baseUrl: string;
  private readonly token: string;
  private readonly onUnauthorized?: () => void;
  private overviewEtag: string | null = null;
  private lastOverview: OverviewResponse | null = null;

  constructor(cfg: { baseUrl: string; token: string; onUnauthorized?: () => void }) {
    this.baseUrl = cfg.baseUrl.trim().replace(/\/+$/, '');
    this.token = cfg.token.trim();
    this.onUnauthorized = cfg.onUnauthorized;
  }

  private async req<T>(method: string, path: string, body?: unknown, signal?: AbortSignal): Promise<T> {
    const headers: Record<string, string> = { Authorization: `Bearer ${this.token}` };
    if (body !== undefined) headers['Content-Type'] = 'application/json';
    const res = await fetch(`${this.baseUrl}${path}`, {
      method,
      headers,
      body: body !== undefined ? JSON.stringify(body) : undefined,
      signal,
    });
    if (res.status === 401) {
      this.onUnauthorized?.();
      throw new ApiError(401, 'Unauthorized: invalid admin token');
    }
    if (!res.ok) throw new ApiError(res.status, await parseError(res), res.headers.get('Retry-After') ?? undefined);
    if (res.status === 204) return undefined as T;
    return (await res.json()) as T;
  }

  async getOverview(signal?: AbortSignal, bypassCache = false): Promise<{ data: OverviewResponse; notModified: boolean }> {
    const headers: Record<string, string> = { Authorization: `Bearer ${this.token}` };
    if (bypassCache) headers['Cache-Control'] = 'no-cache';
    if (this.overviewEtag && this.lastOverview) headers['If-None-Match'] = this.overviewEtag;
    const res = await fetch(`${this.baseUrl}/v1/overview`, { method: 'GET', headers, signal });
    if (res.status === 401) {
      this.onUnauthorized?.();
      throw new ApiError(401, 'Unauthorized: invalid admin token');
    }
    if (res.status === 304 && this.lastOverview) {
      return { data: this.lastOverview, notModified: true };
    }
    if (!res.ok) throw new ApiError(res.status, await parseError(res), res.headers.get('Retry-After') ?? undefined);
    const data = (await res.json()) as OverviewResponse;
    this.overviewEtag = res.headers.get('ETag');
    this.lastOverview = data;
    return { data, notModified: false };
  }

  getStreamStatus = (s: string, sig?: AbortSignal) => this.req<Status>('GET', `/v1/streams/${enc(s)}/status`, undefined, sig);
  getPipeline = (s: string, sig?: AbortSignal) => this.req<PipelineView>('GET', `/v1/pipelines/${enc(s)}`, undefined, sig);
  validatePipeline = (s: string, body: unknown) => this.req<ValidatePipelineResponse>('POST', `/v1/pipelines/${enc(s)}/validate`, body);
  putPipeline = (s: string, body: unknown) => this.req<PipelineView>('PUT', `/v1/pipelines/${enc(s)}`, body);
  rescalePipeline = (s: string, parallelism: number) => this.req<PipelineView>('POST', `/v1/pipelines/${enc(s)}/rescale`, { parallelism });
  advanceWatermark = (s: string, event_time_ms: number) => this.req<void>('POST', `/v1/streams/${enc(s)}/watermark`, { event_time_ms });
  recoverComputeFailure = (s: string, shard: number, id: number, body: ComputeRecovery) =>
    this.req<void>('POST', `/v1/streams/${enc(s)}/compute-failures/${shard}/${id}`, body);
  rerouteDelivery = (s: string, lane: Lane, shard: number, id: number, body: DeliveryReroute) =>
    this.req<{ rerouted: number }>('POST', `/v1/streams/${enc(s)}/delivery-failures/${lane}/${shard}/${id}/reroute`, body);
  listQuarantine = (s: string, sig?: AbortSignal) => this.req<Isolation[]>('GET', `/v1/streams/${enc(s)}/quarantine`, undefined, sig);
  deleteQuarantineItem = (s: string, id: number) => this.req<void>('DELETE', `/v1/streams/${enc(s)}/quarantine/${id}`);
  restoreStream = (s: string, epoch: number, sha256: number[]) => this.req<void>('POST', `/v1/streams/${enc(s)}/restore`, { epoch, sha256 });
  getCluster = (sig?: AbortSignal) => this.req<ClusterStatusView>('GET', '/v1/cluster', undefined, sig);
  transferLeader = (targetNodeId?: number) =>
    this.req<ClusterTransferResult>('POST', '/v1/cluster/transfer-leader', targetNodeId !== undefined ? { target_node_id: targetNodeId } : {});
  triggerSnapshot = () => this.req<ClusterSnapshotResult>('POST', '/v1/cluster/snapshot');
  changeClusterMember = (change: ConfChange) => this.req<ClusterMembershipResult>('POST', '/v1/cluster/members', change);
}
