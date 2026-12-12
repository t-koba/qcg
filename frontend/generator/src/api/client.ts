import type { components } from "./types";

export type GeneratorSummary = components["schemas"]["GeneratorSummary"];
export type GeneratorDetail = components["schemas"]["GeneratorDetail"];
export type RunSnapshot = components["schemas"]["RunSnapshot"];
export type RunQueuePosition = components["schemas"]["RunQueuePosition"];
export type RunEvent = components["schemas"]["RunEvent"];
export type RunListItem = components["schemas"]["RunListItem"];
export type RunListResponse = components["schemas"]["RunListResponse"];
export type RunStatus = components["schemas"]["RunStatus"];
export type ProblemDetails = components["schemas"]["ProblemDetails"];
export type OutputArtifact = components["schemas"]["OutputManifest"]["artifacts"][number];
export type InputField = NonNullable<GeneratorDetail["inputs"]["stages"]>[number]["fields"] extends (infer Field)[]
  ? Field
  : never;
export type FormSpec = NonNullable<RunSnapshot["question"]>;
export type ConfirmSpec = NonNullable<RunSnapshot["confirm"]>;

export type McpServerSummary = components["schemas"]["McpServerSummary"];
export type McpServersResponse = components["schemas"]["McpServerList"];
export type McpAuthorizationResponse = components["schemas"]["McpAuthorizationStart"];

const TOKEN_STORAGE_KEY = "api-token";

/**
 * Bearer token for authenticated instances, held in sessionStorage only.
 * The token never enters a URL, a cookie, or localStorage, and the bundled
 * UI always sends it as an `Authorization` header.
 */
export function storedApiToken(): string {
  if (typeof sessionStorage === "undefined") return "";
  try {
    return sessionStorage.getItem(TOKEN_STORAGE_KEY) ?? "";
  } catch {
    return "";
  }
}

export function setStoredApiToken(token: string): void {
  if (typeof sessionStorage === "undefined") return;
  try {
    const trimmed = token.trim();
    if (trimmed) sessionStorage.setItem(TOKEN_STORAGE_KEY, trimmed);
    else sessionStorage.removeItem(TOKEN_STORAGE_KEY);
  } catch {
    // Storage may be unavailable; the request simply stays unauthenticated.
  }
}

export function authHeaders(): Record<string, string> {
  const token = storedApiToken();
  return token ? { authorization: `Bearer ${token}` } : {};
}

export class ApiClient {
  readonly base = "";

  async get<T>(path: string, signal?: AbortSignal): Promise<T> {
    const response = await fetch(`${this.base}${path}`, { headers: authHeaders(), signal });
    return parseResponse<T>(response);
  }

  async post<T>(path: string, body: unknown, idempotencyKey?: string, signal?: AbortSignal): Promise<T> {
    const headers: Record<string, string> = { ...authHeaders(), "content-type": "application/json" };
    if (idempotencyKey) headers["idempotency-key"] = idempotencyKey;
    const response = await fetch(`${this.base}${path}`, {
      method: "POST",
      headers,
      body: JSON.stringify(body),
      signal,
    });
    return parseResponse<T>(response);
  }

  async startRun<T>(body: unknown, packageSha256: string, idempotencyKey?: string): Promise<T> {
    const headers: Record<string, string> = {
      ...authHeaders(),
      "content-type": "application/json",
      "x-qcg-package-sha256": packageSha256,
    };
    if (idempotencyKey) headers["idempotency-key"] = idempotencyKey;
    const response = await fetch(`${this.base}/api/runs`, {
      method: "POST",
      headers,
      body: JSON.stringify(body),
    });
    return parseResponse<T>(response);
  }

  async put<T>(path: string, body: unknown, idempotencyKey?: string, signal?: AbortSignal): Promise<T> {
    const headers: Record<string, string> = { ...authHeaders(), "content-type": "application/json" };
    if (idempotencyKey) headers["idempotency-key"] = idempotencyKey;
    const response = await fetch(`${this.base}${path}`, {
      method: "PUT",
      headers,
      body: JSON.stringify(body),
      signal,
    });
    return parseResponse<T>(response);
  }

  async delete<T = undefined>(path: string, signal?: AbortSignal): Promise<T> {
    const response = await fetch(`${this.base}${path}`, { method: "DELETE", headers: authHeaders(), signal });
    return parseResponse<T>(response);
  }

  /** Artifact bytes fetched with credentials; callers build a blob URL. */
  async artifactBlob(runId: string, path: string, signal?: AbortSignal): Promise<Blob> {
    const response = await fetch(this.artifactUrl(runId, path), { headers: authHeaders(), signal });
    if (!response.ok) {
      throw new ApiProblemError(await readProblem(response), response.status, response.statusText);
    }
    return response.blob();
  }

  /** Bundle ZIP fetched with credentials. */
  async zipBlob(runId: string, signal?: AbortSignal): Promise<Blob> {
    const response = await fetch(this.zipUrl(runId), { headers: authHeaders(), signal });
    if (!response.ok) {
      throw new ApiProblemError(await readProblem(response), response.status, response.statusText);
    }
    return response.blob();
  }

  /**
   * Opens the run event stream with credentials. EventSource cannot set an
   * Authorization header, so the SPA reads SSE frames from a fetch body.
   */
  async events(runId: string, lastEventId?: number, signal?: AbortSignal): Promise<Response> {
    const headers: Record<string, string> = { ...authHeaders() };
    if (lastEventId !== undefined) headers["last-event-id"] = String(lastEventId);
    const response = await fetch(`/api/runs/${encodeURIComponent(runId)}/events`, { headers, signal });
    if (!response.ok) {
      throw new ApiProblemError(await readProblem(response), response.status, response.statusText);
    }
    return response;
  }

  listMcpServers(signal?: AbortSignal): Promise<McpServersResponse> {
    return this.get<McpServersResponse>("/api/mcp/servers", signal);
  }

  beginMcpAuthorization(serverId: string, signal?: AbortSignal): Promise<McpAuthorizationResponse> {
    return this.post<McpAuthorizationResponse>(
      `/api/mcp/servers/${encodeURIComponent(serverId)}/authorization`,
      {},
      undefined,
      signal,
    );
  }

  cancelPendingMcpAuthorization(serverId: string, signal?: AbortSignal): Promise<void> {
    return this.delete<void>(
      `/api/mcp/servers/${encodeURIComponent(serverId)}/authorization/pending`,
      signal,
    );
  }

  clearMcpAuthorization(serverId: string, signal?: AbortSignal): Promise<void> {
    return this.delete<void>(`/api/mcp/servers/${encodeURIComponent(serverId)}/authorization`, signal);
  }

  listRuns(
    query?: { state?: string; generator_id?: string; since?: string; cursor?: string; limit?: number; order?: string },
    signal?: AbortSignal,
  ): Promise<RunListResponse> {
    const params = new URLSearchParams();
    if (query?.state) params.set("state", query.state);
    if (query?.generator_id) params.set("generator_id", query.generator_id);
    if (query?.since) params.set("since", query.since);
    if (query?.cursor) params.set("cursor", query.cursor);
    if (query?.limit !== undefined) params.set("limit", String(query.limit));
    if (query?.order) params.set("order", query.order);
    const suffix = params.size > 0 ? `?${params.toString()}` : "";
    return this.get<RunListResponse>(`/api/runs${suffix}`, signal);
  }

  queuePosition(runId: string, signal?: AbortSignal): Promise<RunQueuePosition> {
    return this.get<RunQueuePosition>(`/api/runs/${encodeURIComponent(runId)}/queue-position`, signal);
  }

  forkRun(runId: string, atSeq: number, idempotencyKey?: string, signal?: AbortSignal): Promise<RunSnapshot> {
    return this.post<RunSnapshot>(
      `/api/runs/${encodeURIComponent(runId)}/fork`,
      { at_seq: atSeq, state_patch: {} },
      idempotencyKey,
      signal,
    );
  }

  continueRun(runId: string, idempotencyKey?: string, signal?: AbortSignal): Promise<RunSnapshot> {
    return this.post<RunSnapshot>(
      `/api/runs/${encodeURIComponent(runId)}/continue`,
      undefined,
      idempotencyKey,
      signal,
    );
  }

  artifactUrl(runId: string, path: string): string {
    return `${this.base}/api/runs/${encodeURIComponent(runId)}/artifacts/${encodePath(path)}`;
  }

  zipUrl(runId: string): string {
    return `${this.base}/api/runs/${encodeURIComponent(runId)}/artifacts.zip`;
  }
}

async function parseResponse<T>(response: Response): Promise<T> {
  if (!response.ok) {
    const problem = await readProblem(response);
    throw new ApiProblemError(problem, response.status, response.statusText);
  }
  if (response.status === 204) return undefined as T;
  return response.json() as Promise<T>;
}

export async function errorMessage(response: Response): Promise<string> {
  const problem = await readProblem(response);
  return formatProblem(problem) || `${response.status} ${response.statusText}`;
}

export class ApiProblemError extends Error {
  constructor(
    public readonly problem: Partial<ProblemDetails>,
    public readonly status: number,
    statusText: string,
  ) {
    super(formatProblem(problem) || `${status} ${statusText}`);
    this.name = "ApiProblemError";
  }
}

async function readProblem(response: Response): Promise<Partial<ProblemDetails>> {
  const text = await response.text();
  if (!text) return {};
  try {
    const parsed = JSON.parse(text) as unknown;
    return isRecord(parsed) ? parsed : { detail: text };
  } catch {
    return { detail: text };
  }
}

function formatProblem(problem: Partial<ProblemDetails>): string {
  const fields = Array.isArray(problem.errors)
    ? problem.errors.map((error) => `${error.field}: ${error.reason}`).join("; ")
    : "";
  return [problem.detail, fields].filter(Boolean).join(" — ");
}

function isRecord(value: unknown): value is Record<string, unknown> {
  return typeof value === "object" && value !== null && !Array.isArray(value);
}

export function encodePath(path: string): string {
  return path.split("/").map(encodeURIComponent).join("/");
}
