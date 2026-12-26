import { currentMessages } from "./messages";
import { afterEach, describe, expect, it, vi } from "vitest";
import { RunStore } from "./run-store.svelte";
import type { FormSpec, RunSnapshot } from "./api/client";
const snapshot = (seq: number, state: RunSnapshot["state"]): RunSnapshot => ({
  run_id: "test",
  generator_id: "demo",
  seq,
  state,
  invalidation: null,
  queue_position: null,
  queue_position_quality: "unavailable",
  priority: 0,
  labels: {},
  contract_sha256: null,
  metrics: null,
  parent_run_id: null,
  queued_at: null,
  step_summaries: {},
  unresolved_effect: false,
});
afterEach(() => vi.useRealTimers());
it("snapshot requests coalesce and concurrent updates add one followup", async () => {
  const store = new RunStore();
  store.applySnapshot(snapshot(1, "running"));
  const resolvers: Array<(value: RunSnapshot) => void> = [];
  store.api.get = vi.fn(
    () => new Promise((resolve) => resolvers.push(resolve)),
  ) as typeof store.api.get;
  const first = store.refreshRun("test");
  await Promise.resolve();
  const others = Array.from({ length: 64 }, () => store.refreshRun("test"));
  expect(store.api.get).toHaveBeenCalledTimes(1);
  resolvers[0](snapshot(2, "running"));
  await vi.waitFor(() => expect(store.api.get).toHaveBeenCalledTimes(2));
  resolvers[1](snapshot(3, "succeeded"));
  await Promise.all([first, ...others]);
  expect(store.api.get).toHaveBeenCalledTimes(2);
  expect(store.tabs.test.runState).toBe("succeeded");
});
it.each([
  [503, true, 2, "waiting prompt"],
  [403, true, 1, "permanent failure"],
  [503, false, 1, "no queued demand"],
  [503, true, 2, "final failure"],
] as const)("snapshot recovery: %i, queued=%s, gets=%i (%s)", async (status, queued, calls, outcome) => {
  const store = new RunStore();
  store.applySnapshot(snapshot(1, "running"));
  store.currentRun = "test";
  store.ensureSubscribed = vi.fn();
  const question = { id: "approval", title: "Proceed?", fields: [] };
  const final = { status: 502 };
  let reject!: (error: unknown) => void;
  store.api.get = vi.fn()
    .mockImplementationOnce(() => new Promise((_, fail) => { reject = fail; }))
    .mockImplementationOnce(async () => {
      if (outcome === "final failure") {
        store.refreshRun("test"); // More demand cannot mask consecutive failures.
        throw final;
      }
      return { ...snapshot(2, "waiting"), question };
    });
  const pending = store.refreshRun("test");
  await Promise.resolve();
  if (queued) expect(store.refreshRun("test")).toBe(pending);
  const first = { status };
  reject(first);
  if (outcome === "waiting prompt") {
    await pending;
    expect(store.question).toEqual(question);
    store.destroy();
  } else {
    await expect(pending).rejects.toBe(calls === 1 ? first : final);
  }
  expect(store.api.get).toHaveBeenCalledTimes(calls);
});
it("terminal notification settles immediately and recovers snapshot failure; reader releases", async () => {
  vi.useFakeTimers();
  const store = new RunStore();
  store.applySnapshot(snapshot(1, "running"));
  store.currentRun = "test";
  let reads = 0;
  const cancel = vi.fn(async () => {});
  const releaseLock = vi.fn();
  const reader = {
    cancel,
    releaseLock,
    read: vi.fn(async () =>
      ++reads === 1
        ? {
            done: false,
            value: new TextEncoder().encode(
              'data: {"seq":2,"kind":"run_finished","data":{"status":"success"}}\n\n',
            ),
          }
        : { done: true },
    ),
  };
  store.api.events = vi.fn(async () => ({
    body: { getReader: () => reader },
  })) as unknown as typeof store.api.events;
  store.api.get = vi
    .fn()
    .mockResolvedValueOnce(snapshot(1, "running"))
    .mockRejectedValueOnce(new Error("temporary snapshot failure"))
    .mockResolvedValue(snapshot(2, "succeeded")) as typeof store.api.get;
  store.ensureSubscribed("test");
  await vi.advanceTimersByTimeAsync(50);
  expect(store.tabs.test.runState).toBe("succeeded");
  await vi.advanceTimersByTimeAsync(5000);
  expect(cancel).toHaveBeenCalledTimes(1);
  expect(releaseLock).toHaveBeenCalledTimes(1);
  expect(store.tabs.test.lastSnapshotSeq).toBe(2);
  expect(vi.mocked(store.api.get).mock.calls.length).toBeGreaterThanOrEqual(3);
  expect(store.api.events).toHaveBeenCalledTimes(1);
});

it.each(["success", "stale", "failure", "newer error", "leave", "destroy"])(
  "resyncs once for stream_error plus EOF: %s", async (outcome) => {
    vi.useFakeTimers();
    const store = new RunStore(currentMessages("ja"));
    const initial = snapshot(1, "running");
    store.applySnapshot(initial);
    store.currentRun = "test";
    let stream!: ReadableStreamDefaultController<Uint8Array>;
    const body = new ReadableStream<Uint8Array>({ start(controller) { stream = controller; } });
    store.api.events = vi.fn(async () => new Response(body));
    let settle!: () => void;
    const pending = new Promise<void>(resolve => { settle = resolve; });
    const failure = Object.assign(new Error("private"), { status: 403 });
    // A refusal on the open GET rejects both waiters on the shared flight.
    const overlap = outcome === "failure";
    const get = vi.fn().mockImplementation(async () => {
      await pending;
      if (outcome === "stale") return initial;
      if (outcome !== "success" && outcome !== "newer error") throw failure;
      return snapshot(2, "running");
    });
    if (outcome === "success") {
      get.mockImplementationOnce(() => new Promise(resolve => setTimeout(() => resolve(initial), 1)));
    } else if (!overlap) get.mockResolvedValueOnce(initial);
    store.api.get = get;
    store.ensureSubscribed("test");
    await vi.advanceTimersByTimeAsync(0);
    stream.enqueue(new TextEncoder().encode('data: {"kind":"stream_error","seq":2}\n\n'));
    stream.close();
    await vi.advanceTimersByTimeAsync(0);
    expect(store.errorText).toContain("同期しています");
    expect(store.tabs.test.lastStreamSeq).toBe(0);
    if (outcome === "success") {
      await vi.advanceTimersByTimeAsync(1);
      expect(get).toHaveBeenCalledTimes(2);
      expect(store.errorText).toContain("同期しています");
    }
    if (outcome === "stale") store.tabs.test.lastSnapshotSeq = 2;
    if (outcome === "newer error") store.errorText = "newer";
    if (outcome === "leave") store.showForm();
    if (outcome === "destroy") store.destroy();
    settle();
    await vi.advanceTimersByTimeAsync(0);
    expect(get).toHaveBeenCalledTimes(overlap ? 1 : 2);
    if (overlap) {
      expect(store.errorText).toMatch(/スナップショット.*403.*再試行/);
      vi.mocked(store.api.events).mockResolvedValueOnce(new Response(new ReadableStream()));
      get.mockResolvedValueOnce(snapshot(2, "running"));
      await vi.advanceTimersByTimeAsync(1500);
      expect(get).toHaveBeenCalledTimes(2);
      expect(store.tabs.test.lastSnapshotSeq).toBe(2);
      expect(store.errorText).toBe("");
    } else expect(store.errorText).toBe(outcome === "newer error" ? "newer" : "");
    store.destroy();
  },
);

it("recovers snapshot-only prompts on an open stream and supersedes older retries", async () => {
  vi.useFakeTimers();
  const store = new RunStore();
  const initial = snapshot(1, "running");
  store.applySnapshot(initial);
  store.currentRun = "test";
  let stream!: ReadableStreamDefaultController<Uint8Array>;
  const body = new ReadableStream<Uint8Array>({ start(controller) { stream = controller; } });
  const emit = (seq: number, kind: string) => stream.enqueue(new TextEncoder().encode(
    `data: ${JSON.stringify({ seq, kind, data: {} })}\n\n`,
  ));
  store.api.events = vi.fn(async () => new Response(body));
  const question = { id: "mcp-url:test", title: "Connect", fields: [], mcp_urls: [] };
  const confirm = {
    id: "approval", title: "Approve", kind: "write", target: "output",
    dry_run: false, operation_digest: "digest", scope: "invocation",
  };
  const failure = new Error("temporary snapshot failure");
  store.api.get = vi.fn()
    .mockResolvedValueOnce(initial)
    .mockRejectedValueOnce(failure)
    .mockResolvedValueOnce({ ...snapshot(2, "waiting"), question })
    .mockRejectedValueOnce(failure)
    .mockRejectedValueOnce(failure)
    .mockResolvedValueOnce({ ...snapshot(4, "confirming"), confirm });
  store.ensureSubscribed("test");
  await vi.advanceTimersByTimeAsync(0);
  emit(2, "run_waiting");
  await vi.advanceTimersByTimeAsync(499);
  expect(store.question).toBeNull();
  await vi.advanceTimersByTimeAsync(1);
  expect(store.question).toEqual(question);

  emit(3, "run_waiting");
  await vi.advanceTimersByTimeAsync(100);
  emit(4, "confirm_request");
  await vi.advanceTimersByTimeAsync(499);
  expect(store.api.get).toHaveBeenCalledTimes(5);
  expect(store.confirm).toBeNull();
  await vi.advanceTimersByTimeAsync(1);
  expect(store.confirm).toEqual(confirm);
  expect(store.question).toBeNull();
  expect(store.api.events).toHaveBeenCalledTimes(1);
  store.destroy();
  await vi.advanceTimersByTimeAsync(0);
  expect(body.locked).toBe(false);
});

it("an old subscription cleanup preserves the replacement subscription", async () => {
  const store = new RunStore();
  store.applySnapshot(snapshot(1, "running"));
  store.currentRun = "test";
  const completions: Array<(value: { done: boolean }) => void> = [];
  const readers = [0, 1].map(() => ({
    read: vi.fn(() => new Promise((resolve) => completions.push(resolve))),
    cancel: vi.fn(async () => {}),
    releaseLock: vi.fn(),
  }));
  let requests = 0;
  store.api.events = vi.fn(async () => ({
    body: { getReader: () => readers[requests++] },
  })) as unknown as typeof store.api.events;
  store.api.get = vi
    .fn()
    .mockResolvedValue(snapshot(1, "running")) as typeof store.api.get;
  store.ensureSubscribed("test");
  await vi.waitFor(() => expect(completions).toHaveLength(1));
  store.closeTab("test");
  store.applySnapshot(snapshot(1, "running"));
  store.currentRun = "test";
  store.ensureSubscribed("test");
  await vi.waitFor(() => expect(completions).toHaveLength(2));
  completions[0]({ done: true });
  await vi.waitFor(() => expect(readers[0].releaseLock).toHaveBeenCalledOnce());
  store.ensureSubscribed("test");
  expect(store.api.events).toHaveBeenCalledTimes(2);
  store.closeTab("test");
  completions[1]({ done: true });
  await vi.waitFor(() => expect(readers[1].releaseLock).toHaveBeenCalledOnce());
});

it("retries a start with its stored package identity after another generator is selected", async () => {
  const { loadPendingStarts } = await import("./pending-starts");
  const storage = new Map<string, string>();
  vi.stubGlobal("sessionStorage", {
    getItem: (key: string) => storage.get(key) ?? null,
    setItem: (key: string, value: string) => { storage.set(key, value); },
    removeItem: (key: string) => { storage.delete(key); },
  });
  const store = new RunStore();
  const originalHash = "a".repeat(64);
  store.selected = "first-generator";
  store.generators = [
    { id: "first-generator", name: "First", version: "1", description: "" },
    { id: "second-generator", name: "Second", version: "1", description: "" },
  ];
  store.detail = {
    generator: { id: "first-generator", name: "First" },
    package_sha256: originalHash,
  } as unknown as import("./api/client").GeneratorDetail;
  const start = vi.fn().mockRejectedValue(new Error("response lost"));
  store.api.startRun = start as typeof store.api.startRun;
  await expect(store.startRun({ prompt: "same request" })).rejects.toThrow("response lost");
  const placeholder = store.failedPlaceholderId();
  expect(placeholder).not.toBeNull();
  const firstCall = start.mock.calls[0];
  expect(firstCall?.[1]).toBe(originalHash);
  const startKey = store.tabs[placeholder!]?.startKey;
  expect(loadPendingStarts()).toMatchObject([{ startKey, generatorId: "first-generator", packageSha256: originalHash }]);

  store.selected = "second-generator";
  store.detail = {
    generator: { id: "second-generator", name: "Second" },
    package_sha256: "b".repeat(64),
  } as unknown as import("./api/client").GeneratorDetail;
  await expect(store.retryFailedStart(placeholder!)).rejects.toThrow("response lost");
  expect(start).toHaveBeenCalledTimes(2);
  expect(start.mock.calls[1]?.[1]).toBe(originalHash);
  expect(start.mock.calls[1]?.[2]).toBe(startKey);
  expect(start.mock.calls[1]?.[0]).toEqual({ generator_id: "first-generator", inputs: { prompt: "same request" } });
  vi.unstubAllGlobals();
});


it("restores a pending start after reload without replacing its reviewed hash", async () => {
  const { loadPendingStarts } = await import("./pending-starts");
  const storage = new Map<string, string>();
  vi.stubGlobal("sessionStorage", {
    getItem: (key: string) => storage.get(key) ?? null,
    setItem: (key: string, value: string) => { storage.set(key, value); },
    removeItem: (key: string) => { storage.delete(key); },
  });
  const originalHash = "c".repeat(64);
  const original = {
    startKey: "stable-operation-key",
    generatorId: "demo",
    inputs: { prompt: "original body" },
    packageSha256: originalHash,
  };
  const { savePendingStart } = await import("./pending-starts");
  expect(savePendingStart(original)).toBe(true);

  const restored = new RunStore();
  restored.api.get = vi.fn(async (path: string) => {
    if (path === "/api/generators") return [{ id: "demo", name: "Demo", version: "1", description: "" }];
    if (path === "/api/generators/demo") {
      return { generator: { id: "demo", name: "Demo" }, package_sha256: "d".repeat(64) };
    }
    throw new Error(`unexpected GET ${path}`);
  }) as unknown as typeof restored.api.get;
  restored.api.listRuns = vi.fn(async () => ({ items: [], next_cursor: null })) as typeof restored.api.listRuns;
  await restored.initialize();
  const placeholder = `pending-${original.startKey.slice(0, 12)}`;
  expect(restored.currentRun).toBe(placeholder);
  expect(restored.tabs[placeholder]).toMatchObject({
    generatorId: "demo",
    startKey: original.startKey,
    pendingInputs: original.inputs,
    pendingPackageSha256: originalHash,
  });
  expect(loadPendingStarts()).toEqual([original]);
  restored.destroy();
  vi.unstubAllGlobals();
});

it("preserves explicit null answers and defaults only missing values", async () => {
  const store = new RunStore();
  store.applySnapshot(snapshot(1, "succeeded"));
  store.currentRun = "test";
  const question = {
    id: "question-1",
    fields: [{ id: "nullable", default: "fallback" }],
  } as unknown as FormSpec;
  const put = vi.fn().mockResolvedValue(snapshot(2, "succeeded"));
  store.api.put = put as unknown as typeof store.api.put;

  store.question = question;
  store.values = { "question:nullable": null };
  await store.answerQuestion();
  expect(put).toHaveBeenNthCalledWith(
    1,
    "/api/runs/test/questions/question-1",
    { values: { nullable: null } },
    expect.any(String),
  );

  store.question = question;
  store.values = {};
  await store.answerQuestion();
  expect(put).toHaveBeenNthCalledWith(
    2,
    "/api/runs/test/questions/question-1",
    { values: { nullable: "fallback" } },
    expect.any(String),
  );
});


describe("continuing a failed run", () => {
  function failedStore(state: RunSnapshot["state"] = "failed") {
    const store = new RunStore();
    store.applySnapshot(snapshot(1, state));
    store.currentRun = "test";
    store.runState = state;
    store.ensureSubscribed = vi.fn();
    store.refreshRun = vi.fn().mockResolvedValue(undefined);
    store.api.listRuns = vi.fn().mockResolvedValue({ items: [], next_cursor: null }) as typeof store.api.listRuns;
    return store;
  }

  it("applies the child snapshot, selects its tab and refreshes history", async () => {
    const store = failedStore();
    const child = { ...snapshot(1, "queued"), run_id: "child", parent_run_id: "test" };
    const continueRun = vi.fn().mockResolvedValue(child);
    store.api.continueRun = continueRun as typeof store.api.continueRun;

    await store.continueCurrentRun();

    expect(continueRun).toHaveBeenCalledWith("test", expect.any(String));
    expect(store.currentRun).toBe("child");
    expect(store.tabs.child.runState).toBe("queued");
    expect(store.runState).toBe("queued");
    expect(store.tabs.test).toMatchObject({ pendingAction: null, pendingOp: null });
    await vi.waitFor(() => expect(store.api.listRuns).toHaveBeenCalledOnce());
  });

  it.each(["succeeded", "canceled", "interrupted", "running"] as const)("refuses to continue a %s run", async (state) => {
    const store = failedStore(state);
    const continueRun = vi.fn().mockResolvedValue(snapshot(2, "queued"));
    store.api.continueRun = continueRun as typeof store.api.continueRun;

    await store.continueCurrentRun();

    expect(continueRun).not.toHaveBeenCalled();
  });

  it("keeps the failed run state and its continuation key when the request fails", async () => {
    const store = failedStore();
    const continueRun = vi.fn().mockRejectedValue(new Error("request lost"));
    store.api.continueRun = continueRun as typeof store.api.continueRun;

    await expect(store.continueCurrentRun()).rejects.toThrow("request lost");
    const key = store.tabs.test.continueKey;
    expect(key).toEqual(expect.any(String));
    expect(store.currentRun).toBe("test");
    expect(store.tabs.test).toMatchObject({ runState: "failed", pendingAction: null, pendingOp: null });

    // A failed admission is ambiguous too: the retry must replay the same key.
    await expect(store.continueCurrentRun()).rejects.toThrow("request lost");
    expect(continueRun).toHaveBeenNthCalledWith(2, "test", key);
    expect(store.tabs.test.continueKey).toBe(key);
  });

  it("reuses the continuation key after a committed response is lost so only one child exists", async () => {
    const store = failedStore();
    const keys: Array<string | undefined> = [];
    const children: string[] = [];
    const committed = new Map<string, RunSnapshot>();
    const continueRun = vi.fn(async (_runId: string, key?: string) => {
      keys.push(key);
      let child = key ? committed.get(key) : undefined;
      if (!child) {
        child = {
          ...snapshot(1, "queued"),
          run_id: `child-${children.length + 1}`,
          parent_run_id: "test",
        };
        children.push(child.run_id);
        if (key) committed.set(key, child);
      }
      // The first POST committed a child, but its response never reached the UI.
      if (keys.length === 1) throw new Error("response lost after commit");
      return child;
    });
    store.api.continueRun = continueRun as typeof store.api.continueRun;

    await expect(store.continueCurrentRun()).rejects.toThrow("response lost after commit");
    expect(store.currentRun).toBe("test");
    expect(store.tabs.test).toMatchObject({ runState: "failed", pendingAction: null, pendingOp: null });
    expect(children).toHaveLength(1);

    await store.continueCurrentRun();

    expect(keys).toHaveLength(2);
    expect(keys[0]).toEqual(expect.any(String));
    expect(keys[1]).toBe(keys[0]);
    // Same key: the server replays the committed child instead of creating another.
    expect(children).toHaveLength(1);
    expect(store.currentRun).toBe(children[0]);
    expect(store.tabs[children[0]].runState).toBe("queued");
    expect(Object.keys(store.tabs).sort()).toEqual([children[0], "test"].sort());
  });

  it("does not continue while another action is pending or the tab is a placeholder", async () => {
    const store = failedStore();
    const continueRun = vi.fn();
    store.api.continueRun = continueRun as typeof store.api.continueRun;
    store.tabs.test.pendingAction = "starting";

    await store.continueCurrentRun();
    expect(continueRun).not.toHaveBeenCalled();

    store.tabs.test.pendingAction = null;
    store.tabs.test.runId = "pending-local";
    await store.continueCurrentRun();
    expect(continueRun).not.toHaveBeenCalled();
  });
});

it("refreshes the authorized question after a redacted waiting event", async () => {
  const store = new RunStore();
  store.applySnapshot(snapshot(1, "running"));
  store.currentRun = "test";
  const question = {
    id: "mcp-url:example",
    title: "Sign in",
    fields: [],
    mcp_urls: [{ id: "response_0", requester: "server/tool", message: "Open the site", host: "example.test", url: "https://example.test/?token=synthetic" }],
  };
  const get = vi.fn().mockResolvedValue({ ...snapshot(2, "waiting"), question });
  store.api.get = get as typeof store.api.get;
  store.api.events = vi.fn(async () => new Response(new ReadableStream({
    start(controller) {
      controller.enqueue(new TextEncoder().encode(`data: ${JSON.stringify({
        seq: 2, kind: "run_waiting", data: { question_id: question.id, question: { id: question.id, title: "Private MCP URL interaction", fields: [], mcp_urls: [] } },
      })}\n\n`));
    },
  }))) as typeof store.api.events;
  store.ensureSubscribed("test");
  try {
    await vi.waitFor(() => expect(store.question?.mcp_urls?.[0].url).toBe(question.mcp_urls[0].url));
    expect(get).toHaveBeenCalledWith("/api/runs/test", expect.any(AbortSignal));
  } finally {
    store.closeTab("test");
  }
});

it("answers restored mixed elicitation, then retries only on explicit submission", async () => {
  const store = new RunStore();
  const pending = {
    ...snapshot(1, "waiting"),
    question: {
      id: "mcp-url:first",
      title: "External steps",
      fields: [{ id: "response_0", default: "in-band value" } as FormSpec["fields"][number]],
      mcp_urls: [{ id: "response_1", requester: "server/tool", message: "Sign in", host: "example.test", url: "https://example.test/" }],
    },
  };
  const retry = { ...snapshot(2, "waiting"), question: { id: "mcp-url:retry", title: "Waiting", fields: [], mcp_urls: [] } };
  const put = vi.fn().mockResolvedValueOnce(retry).mockResolvedValueOnce(snapshot(3, "succeeded"));
  store.api.put = put as unknown as typeof store.api.put;
  store.currentRun = "test";
  store.applySnapshot(pending);
  expect(put).not.toHaveBeenCalled();

  await store.answerQuestion({ response_1: "accept" });
  expect(put).toHaveBeenNthCalledWith(1, "/api/runs/test/questions/mcp-url%3Afirst",
    { values: { response_0: "in-band value", response_1: "accept" } }, expect.any(String));
  expect(store.question?.id).toBe(retry.question.id);
  expect(put).toHaveBeenCalledTimes(1);
  await store.answerQuestion();
  expect(put).toHaveBeenNthCalledWith(2, "/api/runs/test/questions/mcp-url%3Aretry", { values: {} }, expect.any(String));
});

describe("queue position polling", () => {
  const queuedSnapshot = (runId: string, seq: number, position: number | null): RunSnapshot => ({
    ...snapshot(seq, "queued"),
    run_id: runId,
    queue_position: position,
    queue_position_quality: position === null ? "unavailable" : "exact",
    queued_at: "2026-12-01T00:00:00Z",
  });

  function queuedStore(runId = "test", language = "en") {
    const store = new RunStore(currentMessages(language));
    store.ensureSubscribed = vi.fn();
    store.refreshRun = vi.fn().mockResolvedValue(undefined);
    store.applySnapshot(queuedSnapshot(runId, 1, 2));
    store.selectTab(runId);
    return store;
  }

  it("refreshes the selected queued run on cadence and keeps exact semantics", async () => {
    vi.useFakeTimers();
    try {
      const store = queuedStore();
      const queuePosition = vi.fn().mockResolvedValue({
        run_id: "test",
        state: "queued",
        queue_position: 1,
        queue_position_quality: "exact",
      });
      store.api.queuePosition = queuePosition as typeof store.api.queuePosition;
      vi.mocked(store.refreshRun).mockClear();
      expect(queuePosition).not.toHaveBeenCalled();
      await vi.advanceTimersByTimeAsync(5_000);
      expect(queuePosition).toHaveBeenCalledTimes(1);
      expect(queuePosition).toHaveBeenCalledWith("test", expect.any(AbortSignal));
      expect(store.tabs.test.queuePosition).toBe(1);
      expect(store.tabs.test.queuePositionQuality).toBe("exact");
      expect(store.queuePosition).toBe(1);
      await vi.advanceTimersByTimeAsync(5_000);
      expect(queuePosition).toHaveBeenCalledTimes(2);
      expect(store.tabs.test.runState).toBe("queued");
      expect(store.refreshRun).not.toHaveBeenCalled();
      store.destroy();
    } finally {
      vi.useRealTimers();
    }
  });

  it.each([
    [401, "en", /API token.*sidebar/],
    [401, "ja", /API トークン.*サイドバー/],
    [403, "en", /403.*retry/],
    [403, "ja", /キュー.*403.*再試行/],
  ] as const)("stops on HTTP %i until explicit selection (%s)", async (status, language, guidance) => {
    vi.useFakeTimers();
    const store = queuedStore("test", language);
    store.api.queuePosition = vi.fn()
      .mockRejectedValueOnce({ status, message: "private details" })
      .mockResolvedValue(queuedSnapshot("test", 1, 1));
    await vi.advanceTimersByTimeAsync(5_000);
    for (const view of [store, store.tabs.test]) {
      expect(view.queuePosition).toBeNull();
      expect(view.queuePositionQuality).toBe("unavailable");
    }
    expect(store.errorText).toMatch(guidance);
    expect(store.errorText).not.toContain("private details");
    store.applySnapshot(queuedSnapshot("other", 1, 3));
    await vi.advanceTimersByTimeAsync(10_000);
    expect(store.api.queuePosition).toHaveBeenCalledOnce();
    store.selectTab("test");
    await vi.advanceTimersByTimeAsync(5_000);
    expect(store.queuePosition).toBe(1);
    store.destroy();
  });

  it("ignores superseded refusals and retries transient failures", async () => {
    vi.useFakeTimers();
    const store = queuedStore();
    store.api.queuePosition = vi.fn().mockRejectedValueOnce({ status: 401 })
      .mockRejectedValueOnce({ status: 429 }).mockRejectedValueOnce(new Error())
      .mockResolvedValue(queuedSnapshot("test", 1, 1));
    const stale = store.pollQueuePosition("test");
    store.applySnapshot(queuedSnapshot("test", 1, 4));
    await stale;
    await vi.advanceTimersByTimeAsync(10_000);
    expect(store.errorText).toBe("");
    expect(store.queuePosition).toBe(4);
    await vi.advanceTimersByTimeAsync(5_000);
    expect(store.queuePosition).toBe(1);
    store.destroy();
  });

  it("does not restart polling or events when a selection refresh settles after destroy", async () => {
    vi.useFakeTimers();
    const store = new RunStore();
    let resolve!: (value: RunSnapshot) => void;
    store.api.get = vi.fn().mockReturnValue(new Promise<RunSnapshot>(done => { resolve = done; }));
    store.api.events = vi.fn().mockReturnValue(new Promise(() => {}));
    store.api.queuePosition = vi.fn();
    store.applySnapshot(queuedSnapshot("test", 1, 2));
    store.selectTab("test");
    await vi.advanceTimersByTimeAsync(0);
    expect(store.api.get).toHaveBeenCalledOnce();
    store.destroy();
    resolve(queuedSnapshot("test", 2, 1));
    await vi.advanceTimersByTimeAsync(10_000);
    expect(store.api.events).toHaveBeenCalledOnce();
    expect(store.api.queuePosition).not.toHaveBeenCalled();
  });

  it.each(["running", "queued"] as const)("ignores stale %s polls after requeue without resetting cadence", async state => {
    vi.useFakeTimers();
    const store = queuedStore();
    let resolve!: (value: RunSnapshot) => void;
    store.api.queuePosition = vi.fn()
      .mockReturnValueOnce(new Promise<RunSnapshot>(done => { resolve = done; }))
      .mockResolvedValue(queuedSnapshot("test", 1, 1));
    await vi.advanceTimersByTimeAsync(7_500);
    store.applySnapshot(queuedSnapshot("test", 1, 4));
    await vi.advanceTimersByTimeAsync(2_500);
    expect(store.api.queuePosition).toHaveBeenCalledOnce();
    resolve(state === "running" ? snapshot(1, state) : queuedSnapshot("test", 1, 3));
    await vi.advanceTimersByTimeAsync(0);
    expect(store.runState).toBe("queued");
    expect(store.queuePosition).toBe(4);
    await vi.advanceTimersByTimeAsync(5_000);
    expect(store.api.queuePosition).toHaveBeenCalledTimes(2);
    expect(store.queuePosition).toBe(1);
    store.destroy();
  });

  function waitingDequeue(language = "en") {
    vi.useFakeTimers();
    const store = queuedStore("test", language);
    store.api.queuePosition = vi.fn().mockResolvedValue(snapshot(2, "waiting"));
    store.refreshRun = RunStore.prototype.refreshRun.bind(store);
    return store;
  }

  it("recovers the waiting prompt without polling again", async () => {
    const store = waitingDequeue();
    const question = { id: "approval", title: "Proceed?", fields: [] };
    let resolveEarlier!: (snapshot: RunSnapshot) => void;
    store.api.get = vi.fn()
      .mockImplementationOnce(() => new Promise(resolve => { resolveEarlier = resolve; }))
      .mockRejectedValueOnce({ status: 503 })
      .mockResolvedValue({ ...snapshot(3, "waiting"), question });
    const pending = store.refreshRun("test");
    await vi.advanceTimersByTimeAsync(5_000);
    expect(store.runState).toBe("waiting");
    resolveEarlier(snapshot(2, "running"));
    await expect(pending).rejects.toEqual({ status: 503 });
    await vi.advanceTimersByTimeAsync(499);
    expect(store.runState).toBe("waiting");
    expect(store.question).toBeNull();
    await vi.advanceTimersByTimeAsync(5_001);
    expect(store.question?.id).toBe(question.id);
    expect(store.errorText).toBe("");
    expect(store.api.get).toHaveBeenCalledTimes(3);
    expect(store.api.queuePosition).toHaveBeenCalledOnce();
    store.destroy();
  });

  it.each([[403, 1], [503, 5]])("reports snapshot HTTP %i safely after %i attempts", async (status, attempts) => {
    const store = waitingDequeue(status === 403 ? "ja" : "en");
    store.api.get = vi.fn().mockRejectedValue({ status, message: "private" });
    await vi.advanceTimersByTimeAsync(20_000);
    expect(store.api.get).toHaveBeenCalledTimes(attempts);
    expect(store.errorText).toMatch(status === 403 ? /スナップショット.*403.*再試行/ : /snapshot refresh failed\. .*retry/);
    expect(store.errorText).not.toContain("private");
    expect(store.tabs.test.queuePollRefused).toBeUndefined();
    store.destroy();
  });

  it.each(["snapshot", "destroy"])("drops pending retries after %s", async reason => {
    const store = waitingDequeue();
    store.api.get = vi.fn().mockRejectedValue(new Error("offline"));
    await vi.advanceTimersByTimeAsync(5_000);
    if (reason === "destroy") store.destroy();
    else store.applySnapshot(snapshot(1, "running"));
    await vi.advanceTimersByTimeAsync(10_000);
    expect(store.api.get).toHaveBeenCalledOnce();
    expect(store.errorText).toBe("");
    store.destroy();
  });

  it("allows another tab to poll and ignores a late snapshot refusal", async () => {
    const store = waitingDequeue();
    const other = queuedSnapshot("other", 1, 1);
    store.applySnapshot(other);
    let reject!: (error: unknown) => void;
    store.api.get = vi.fn().mockReturnValueOnce(new Promise((_, fail) => { reject = fail; }))
      .mockResolvedValue(other);
    await vi.advanceTimersByTimeAsync(5_000);
    store.selectTab("other");
    vi.mocked(store.api.queuePosition).mockResolvedValue(other);
    await vi.advanceTimersByTimeAsync(5_000);
    expect(store.api.queuePosition).toHaveBeenLastCalledWith("other", expect.any(AbortSignal));
    reject({ status: 403 });
    await vi.advanceTimersByTimeAsync(0);
    expect(store.errorText).toBe("");
    store.destroy();
  });

  it("applies dequeue, performs one snapshot refresh, then stops", async () => {
    vi.useFakeTimers();
    try {
      const store = queuedStore();
      const queuePosition = vi.fn().mockResolvedValue({
        run_id: "test",
        state: "running",
        queue_position: null,
        queue_position_quality: "unavailable",
      });
      store.api.queuePosition = queuePosition as typeof store.api.queuePosition;
      vi.mocked(store.refreshRun).mockClear();
      await vi.advanceTimersByTimeAsync(5_000);
      expect(store.errorText).toBe("");
      expect(queuePosition).toHaveBeenCalledTimes(1);
      expect(store.tabs.test.runState).toBe("running");
      expect(store.tabs.test.queuePosition).toBeNull();
      expect(store.tabs.test.queuePositionQuality).toBe("unavailable");
      expect(store.refreshRun).toHaveBeenCalledTimes(1);
      expect(store.refreshRun).toHaveBeenCalledWith("test");
      await vi.advanceTimersByTimeAsync(15_000);
      expect(queuePosition).toHaveBeenCalledTimes(1);
      store.destroy();
    } finally {
      vi.useRealTimers();
    }
  });

  it("stops on tab switch and destruction", async () => {
    vi.useFakeTimers();
    try {
      const store = new RunStore();
      store.ensureSubscribed = vi.fn();
      store.refreshRun = vi.fn().mockResolvedValue(undefined);
      store.applySnapshot(queuedSnapshot("first", 1, 2));
      store.applySnapshot(queuedSnapshot("second", 1, 1));
      store.selectTab("first");
      const queuePosition = vi.fn().mockImplementation(async (runId: string) => ({
        run_id: runId,
        state: "queued",
        queue_position: 1,
        queue_position_quality: "exact",
      }));
      store.api.queuePosition = queuePosition as typeof store.api.queuePosition;
      await vi.advanceTimersByTimeAsync(5_000);
      expect(queuePosition).toHaveBeenCalledWith("first", expect.any(AbortSignal));
      const callsBeforeSwitch = queuePosition.mock.calls.length;
      store.selectTab("second");
      // The neighbor snapshot state is queued, so the poll restarts for it;
      // the previous run must see no further requests.
      const firstCalls = queuePosition.mock.calls.filter(([runId]) => runId === "first").length;
      await vi.advanceTimersByTimeAsync(10_000);
      expect(queuePosition.mock.calls.filter(([runId]) => runId === "first").length).toBe(firstCalls);
      expect(queuePosition.mock.calls.some(([runId]) => runId === "second")).toBe(true);
      expect(callsBeforeSwitch).toBeGreaterThanOrEqual(1);
      store.destroy();
      const total = queuePosition.mock.calls.length;
      await vi.advanceTimersByTimeAsync(10_000);
      expect(queuePosition.mock.calls.length).toBe(total);
    } finally {
      vi.useRealTimers();
    }
  });

  it("pauses while hidden and refreshes immediately when visible", async () => {
    vi.useFakeTimers();
    const listeners = new Map<string, Array<() => void>>();
    const fakeDocument = {
      visibilityState: "visible" as "visible" | "hidden",
      addEventListener: vi.fn((kind: string, listener: () => void) => {
        const existing = listeners.get(kind) ?? [];
        existing.push(listener);
        listeners.set(kind, existing);
      }),
      removeEventListener: vi.fn((kind: string, listener: () => void) => {
        listeners.set(kind, (listeners.get(kind) ?? []).filter((candidate) => candidate !== listener));
      }),
      dispatchEvent: vi.fn(() => {
        for (const listener of listeners.get("visibilitychange") ?? []) listener();
        return true;
      }),
    };
    vi.stubGlobal("document", fakeDocument);
    try {
      const store = queuedStore();
      const queuePosition = vi.fn().mockResolvedValue({
        run_id: "test",
        state: "queued",
        queue_position: 1,
        queue_position_quality: "exact",
      });
      store.api.queuePosition = queuePosition as typeof store.api.queuePosition;
      // The poll installs its visibility listener on start.
      expect(fakeDocument.addEventListener).toHaveBeenCalledWith("visibilitychange", expect.any(Function));
      fakeDocument.visibilityState = "hidden";
      await vi.advanceTimersByTimeAsync(15_000);
      expect(queuePosition).not.toHaveBeenCalled();
      fakeDocument.visibilityState = "visible";
      fakeDocument.dispatchEvent();
      await vi.waitFor(() => expect(queuePosition).toHaveBeenCalledTimes(1));
      await vi.advanceTimersByTimeAsync(5_000);
      expect(queuePosition).toHaveBeenCalledTimes(2);
      store.destroy();
    } finally {
      vi.unstubAllGlobals();
      vi.useRealTimers();
    }
  });
});

const openStream = () => {
  let stream!: ReadableStreamDefaultController<Uint8Array>;
  const body = new ReadableStream<Uint8Array>({ start(controller) { stream = controller; } });
  return { body, stream };
};
const encode = (events: object[]) => new TextEncoder().encode(
  events.map(event => `data: ${JSON.stringify(event)}\n\n`).join(""));

it("marks only the tab that evicts an event, not a full window or a replay", async () => {
  vi.useFakeTimers();
  const store = new RunStore();
  store.currentRun = "test";
  store.applySnapshot(snapshot(1500, "succeeded"));
  const { body, stream } = openStream();
  store.api.events = vi.fn(async () => new Response(body));
  store.ensureSubscribed("test");
  const events = Array.from({ length: 499 }, (_, i) => ({ seq: 1001 + i, kind: "detail" }));
  stream.enqueue(encode([{ seq: 1000, kind: "step_started", path: "a" }, ...events, events[498]]));
  await vi.advanceTimersByTimeAsync(0);
  expect(store.events).toHaveLength(500);
  expect(store.tabs.test.eventsTrimmed).toBe(false);
  stream.enqueue(encode([{ seq: 1500, kind: "detail" }]));
  await vi.advanceTimersByTimeAsync(0);
  expect(store.events).toHaveLength(500);
  expect(store.events[0].seq).toBe(1001);
  expect(store.tabs.test).toMatchObject({ eventsTrimmed: true, lastStreamSeq: 1500 });
  expect(store.nodeProgress[0].status).toBe("running");
  expect(store.logState).toBeNull();
  store.applySnapshot({ ...snapshot(0, "succeeded"), run_id: "other" });
  expect(store.tabs.other.eventsTrimmed).toBe(false);
  store.destroy();
});

it.each(["settled", "open", "before marker", "repeat", "slow", "marker", "reopen", "silent", "empty", "leave"])(
  "drains history across terminal snapshots: %s", async (scenario) => {
    vi.useFakeTimers();
    const store = new RunStore();
    const initial = snapshot(1, "running");
    const lagged = scenario !== "open" && scenario !== "settled";
    const first = openStream(), replay = lagged ? openStream() : first;
    store.api.events = vi.fn().mockResolvedValueOnce(new Response(first.body))
      .mockImplementationOnce(async () => new Response(replay.body));
    const terminal = snapshot(4, "succeeded");
    const settledOnOpen = !lagged || scenario === "before marker" || scenario === "repeat";
    const delayed = (ms: number) => () => new Promise(resolve => setTimeout(() => resolve(terminal), ms));
    store.api.get = scenario === "slow"
      ? vi.fn().mockImplementationOnce(delayed(50)).mockImplementationOnce(delayed(14000))
      : vi.fn().mockResolvedValueOnce(settledOnOpen ? terminal : initial)
        .mockResolvedValueOnce(scenario === "reopen" ? initial : terminal).mockResolvedValue(terminal);
    if (scenario === "settled") {
      await store.openRun("test");
    } else {
      store.applySnapshot(initial);
      store.currentRun = "test";
      store.ensureSubscribed("test");
    }
    await vi.advanceTimersByTimeAsync(0);
    const started = { seq: 1, kind: "step_started", path: "a" };
    if (lagged) {
      first.stream.enqueue(encode([started, { seq: 99, kind: "lagged" }]));
      first.stream.close();
      await vi.advanceTimersByTimeAsync(0);
      expect(store.tabs.test.lastStreamSeq).toBe(1);
      expect(store.api.get).toHaveBeenCalledTimes(settledOnOpen || scenario === "slow" ? 1 : 2);
      if (scenario === "leave") {
        store.showForm();
        await vi.advanceTimersByTimeAsync(30000);
        expect(store.api.events).toHaveBeenCalledTimes(1);
        return;
      }
      await vi.advanceTimersByTimeAsync(1500);
      if (scenario === "slow") expect(store.api.get).toHaveBeenCalledTimes(2);
      expect(store.api.events).toHaveBeenNthCalledWith(2, "test", 1, expect.any(AbortSignal));
    }
    expect(store.runState).toBe("succeeded");
    if (scenario === "repeat") replay.stream.enqueue(encode([{ seq: 100, kind: "lagged" }]));
    else if (scenario === "empty") replay.stream.close();
    else if (scenario !== "silent") {
      expect(replay.body.locked).toBe(true);
      replay.stream.enqueue(encode([
        started,
        { seq: 2, kind: "step_finished", path: "a", data: { status: "success" } },
        { seq: 3, kind: "run_canceled" }, { seq: 4, kind: "detail" },
      ]));
      await vi.advanceTimersByTimeAsync(0);
      expect(store.events.map(event => event.seq)).toEqual([1, 2, 3, 4]);
      expect(store.nodeProgress[0].status).toBe("succeeded");
      expect(store.runState).toBe("succeeded");
      expect(replay.body.locked).toBe(false);
      store.selectTab("test");
    }
    await vi.advanceTimersByTimeAsync(30000);
    expect(replay.body.locked).toBe(false);
    expect(store.api.events).toHaveBeenCalledTimes(lagged ? 2 : 1);
    store.destroy();
  },
);

it.each(["partial EOF", "malformed JSON", "missing cursor", "timeout", "refusal", "network error"])(
  "resumes an incomplete terminal log only on request after %s", async (stop) => {
    vi.useFakeTimers();
    const store = new RunStore();
    store.currentRun = "test";
    store.applySnapshot(snapshot(2, "succeeded"));
    store.errorText = "unrelated";
    const frame = (seq: number) => `data: {"seq":${seq},"kind":"detail"}\n\n`;
    const broken = stop === "malformed JSON" ? "{" : stop === "missing cursor" ? '{"kind":"detail"}' : null;
    const partial = stop === "partial EOF" || broken !== null;
    const events = vi.fn();
    if (partial) {
      const tail = broken ? `data: ${broken}\n\n${frame(2)}` : "";
      events.mockResolvedValueOnce(new Response(frame(1) + tail));
    } else if (stop === "timeout") events.mockResolvedValueOnce(new Response(new ReadableStream()));
    else events.mockRejectedValueOnce(stop === "refusal" ? { status: 403 } : new TypeError());
    store.api.events = events.mockResolvedValueOnce(new Response((partial ? "" : frame(1)) + frame(2)));
    store.ensureSubscribed("test");
    expect(store.logState).toBe("loading");
    await vi.advanceTimersByTimeAsync(30000);
    expect(events).toHaveBeenCalledOnce();
    expect(store.logState).toBe("incomplete");
    if (stop === "refusal") expect(store.currentTab()?.logRefusal).toContain("403");
    store.resumeLog();
    store.resumeLog();
    expect(store.logState).toBe("loading");
    expect(events).toHaveBeenNthCalledWith(2, "test", partial ? 1 : undefined, expect.any(AbortSignal));
    await vi.advanceTimersByTimeAsync(30000);
    expect(events).toHaveBeenCalledTimes(2);
    expect(store.logState).toBeNull();
    expect(store.currentTab()?.logRefusal).toBeUndefined();
    expect(store.errorText).toBe("unrelated");
    expect(store.events.map(event => event.seq)).toEqual([1, 2]);
    store.destroy();
  },
);
