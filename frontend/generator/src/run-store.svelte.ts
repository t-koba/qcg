import { SvelteMap } from "svelte/reactivity";
import { currentMessages } from "./messages";
import { ApiClient, type ConfirmSpec, type FormSpec, type GeneratorDetail, type GeneratorSummary, type InputField, type OutputArtifact, type RunEvent, type RunListResponse, type RunQueuePosition, type RunSnapshot, type RunStatus } from "./api/client";
import { SseParser } from "./api/sse";
import { loadPendingStarts, removePendingStart, savePendingStart } from "./pending-starts";
import { evalWhen } from "./expr/loader";
import { encodeBase64, validateFileInput } from "./field";
import {
  applyNodeProgress,
  emptyNodeProgress,
  materialize,
  record,
  type NodeProgressAggregate,
} from "./progress";
import {
  decodeView,
  encodeView,
  MAX_PERSISTED_TABS,
  VIEW_STATE_VERSION,
  VIEW_STORAGE_KEY,
} from "./view-persistence";

const RUN_READ_TIMEOUT_MS = 15_000;
interface RunSource {
  controller: AbortController;
  deadline?: ReturnType<typeof setTimeout>;
  close(): void;
}
function boundReplay(source: RunSource): void {
  source.deadline ??= setTimeout(source.close, RUN_READ_TIMEOUT_MS);
}
const CANCEL_REQUEST_TIMEOUT_MS = 15_000;
const RETRYABLE_HTTP_STATUSES = new Set([408, 425, 429, 500, 502, 503, 504]);
function httpStatus(error: unknown): number | undefined {
  const status = (error as { status?: unknown } | null)?.status;
  return typeof status === "number" ? status : undefined;
}
function refusalStatus(error: unknown): number | undefined {
  const status = httpStatus(error);
  return status !== undefined && !RETRYABLE_HTTP_STATUSES.has(status)
    ? status : undefined;
}
// Events retained per tab for the technical detail list. Trimming is
// display-only: node progress is a separate aggregate and stream resumption
// uses `lastStreamSeq`, so nothing observable is lost.
const MAX_RETAINED_EVENTS = 500;
/** Cadence for the lightweight queue-position poll of the selected queued run. */
export const QUEUE_POSITION_POLL_INTERVAL_MS = 5_000;
const RUN_HASH_PREFIX = "#/runs/";
type PendingAction = "starting" | "answering" | "approving" | "denying" | "canceling";

/** Per-run view backing one workspace tab. */
export interface RunTab {
  runId: string;
  generatorId: string;
  generatorName: string;
  runState: RunStatus | "idle" | "loading";
  events: RunEvent[];
  eventsTrimmed: boolean;
  /**
   * Node status folded from the whole stream, kept outside `events` so a
   * trimmed display window never loses a node's outcome.
   */
  nodeProgressState: NodeProgressAggregate;
  artifacts: OutputArtifact[];
  question: FormSpec | null;
  confirm: ConfirmSpec | null;
  /** `question:*` answer values owned by this run. */
  answers: Record<string, unknown>;
  queuePollRefused?: boolean;
  queuePosition: number | null;
  queuePositionQuality: "exact" | "estimated" | "unavailable";
  queuedAt: string | null;
  pendingAction: PendingAction | null;
  lastSnapshotSeq: number;
  /**
   * Last sequence position seen on the event stream. Distinct from
   * `lastSnapshotSeq` (snapshot and fork cursor) and independent of the
   * trimmed display window, so a reconnect resumes exactly where it stopped.
   */
  lastStreamSeq: number;
  logRefusal?: string;
  snapshotVersion: number;
  /** Operation token owning pendingAction, independent of snapshotVersion. */
  pendingOp: string | null;
  /** Stable idempotency key for the start request. */
  startKey: string | null;
  /** Inputs for retrying the same start operation with the same key. */
  pendingInputs: Record<string, unknown> | null;
  /** Exact package identity reviewed when this start operation was created. */
  pendingPackageSha256: string | null;
  /** Stable idempotency key reused across cancel retries. */
  cancelKey: string | null;
  /** Stable idempotency key reused across continuation retries. */
  continueKey: string | null;
}

function emptyTab(runId: string, generatorId: string, generatorName: string): RunTab {
  // Replace the window as a unit; the tab's deep proxy need not track each frame.
  let events = $state.raw<RunEvent[]>([]);
  return {
    runId,
    generatorId,
    generatorName,
    runState: "running",
    get events() { return events; },
    set events(window: RunEvent[]) { events = window; },
    eventsTrimmed: false,
    nodeProgressState: emptyNodeProgress(),
    artifacts: [],
    question: null,
    confirm: null,
    answers: {},
    queuePosition: null,
    queuePositionQuality: "unavailable",
    queuedAt: null,
    pendingAction: null,
    lastSnapshotSeq: 0,
    lastStreamSeq: 0,
    snapshotVersion: 0,
    pendingOp: null,
    startKey: null,
    pendingInputs: null,
    pendingPackageSha256: null,
    cancelKey: null,
    continueKey: null,
  };
}

export class RunStore {
  constructor(private readonly messages = currentMessages()) {}

  api = $state(new ApiClient());
  generators = $state<GeneratorSummary[]>([]);
  selected = $state("");
  detail = $state<GeneratorDetail | null>(null);
  activeFields = $state<InputField[]>([]);
  values = $state<Record<string, unknown>>({});
  /** Open tabs keyed by run id. The selected tab mirrors into the fields below. */
  tabs = $state<Record<string, RunTab>>({});
  tabOrder = $state<string[]>([]);
  /** Run history from the server list API. */
  runs = $state<RunListResponse["items"]>([]);
  historyState = $state("");
  /** True when the server reports more history beyond the fetched pages. */
  historyHasMore = $state(false);
  /** Client-side visible count; Load more raises it without refetching. */
  historyLimit = $state(20);
  currentRun = $state("");
  runState = $state<RunStatus | "idle" | "loading">("idle");
  events = $derived(this.currentTab()?.events ?? []);
  artifacts = $state<OutputArtifact[]>([]);
  question = $state<FormSpec | null>(null);
  confirm = $state<ConfirmSpec | null>(null);
  queuePosition = $state<number | null>(null);
  queuePositionQuality = $state<"exact" | "estimated" | "unavailable">("unavailable");
  queuedAt = $state<string | null>(null);
  #feedback = $state.raw<{ text: string; snapshot?: "pending" | "failed" }>({ text: "" });
  get errorText(): string { return this.#feedback.text; }
  set errorText(text: string) { this.#feedback = { text }; }
  pendingAction = $state<PendingAction | null>(null);
  nodeProgress = $derived(
    materialize(
      (this.currentRun ? this.tabs[this.currentRun]?.nodeProgressState : undefined) ??
        emptyNodeProgress(),
    ),
  );

  #sources = new SvelteMap<string, RunSource>();
  #refreshes = new Map<string, { promise: Promise<void>; again: boolean }>();
  #selectionController: AbortController | null = null;
  #cancelController: AbortController | null = null;
  #selectionVersion = 0;
  #fieldVersion = 0;
  #destroyed = false;
  #restoring = false;
  #hashListener: ((event: HashChangeEvent) => void) | null = null;
  #queuePollTimer: ReturnType<typeof setInterval> | null = null;
  #queuePollInflight = false;
  #queuePollRunId: string | null = null;
  #queuePollGeneration = 0;
  #viewGeneration = 0;
  #visibilityListener: (() => void) | null = null;

  orderedTabs(): RunTab[] {
    return this.tabOrder
      .map((runId) => this.tabs[runId])
      .filter((tab): tab is RunTab => tab !== undefined);
  }

  async initialize(): Promise<void> {
    if (this.#destroyed) return;
    // Suppress view persistence until the saved screen is restored so the
    // initial generator selection cannot overwrite stored tabs with empty state.
    this.#restoring = true;
    try {
      await this.loadGenerators();
      if (this.#destroyed) return;
      await this.withError(() => this.refreshRuns());
      if (this.#destroyed) return;
      await this.withError(() => this.restorePersistedView());
      if (this.#destroyed) return;
      this.restorePendingStarts();
    } finally {
      this.#restoring = false;
    }
    const hashRunId = readHashRunId();
    if (hashRunId) {
      await this.withError(() => this.openRun(hashRunId));
    }
    if (!this.#destroyed && !this.#hashListener && typeof window !== "undefined") {
      this.#hashListener = () => {
        const runId = readHashRunId();
        if (runId && runId !== this.currentRun) {
          void this.withError(() => this.openRun(runId));
        } else if (!runId && this.currentRun) {
          this.showForm();
        }
      };
      window.addEventListener("hashchange", this.#hashListener);
    }
  }

  destroy(): void {
    this.#destroyed = true;
    this.#selectionController?.abort();
    this.#selectionController = null;
    this.#cancelController?.abort();
    this.#cancelController = null;
    this.#closeEventSource();
    this.stopQueuePoll();
    if (this.#hashListener && typeof window !== "undefined") {
      window.removeEventListener("hashchange", this.#hashListener);
      this.#hashListener = null;
    }
  }

  /**
   * Lightweight queue freshness poll for the selected visible queued run.
   * Only that tab polls, every 5 s, single-flight; the timer pauses while
   * the document is hidden and resumes with an immediate refresh when
   * visible. Stops on tab switch, destruction, or once the state is no
   * longer queued. Dequeue applies state before recovering snapshot fields.
   */
  async pollQueuePosition(runId: string): Promise<void> {
    if (this.#destroyed || this.#queuePollInflight) return;
    if (typeof document !== "undefined" && document.visibilityState === "hidden") return;
    const tab = this.tabs[runId];
    if (!tab || tab.queuePollRefused || runId !== this.currentRun || tab.runState !== "queued") {
      if (this.#queuePollRunId === runId) this.stopQueuePoll();
      return;
    }
    const generation = this.#queuePollGeneration;
    this.#queuePollInflight = true;
    try {
      const position: RunQueuePosition = await this.api.queuePosition(
        runId,
        AbortSignal.timeout(RUN_READ_TIMEOUT_MS),
      );
      if (generation !== this.#queuePollGeneration) return;
      const current = this.tabs[runId];
      if (!current || runId !== this.currentRun) return;
      if (position.state !== "queued") {
        current.runState = position.state;
        current.queuePosition = null;
        current.queuePositionQuality = "unavailable";
        this.tabs = { ...this.tabs };
        this.restoreView(current);
        this.stopQueuePoll();
        // Return without awaiting: release the poll slot in finally now.
        return this.#syncSnapshot(runId);
      }
      current.queuePosition = position.queue_position ?? null;
      current.queuePositionQuality = position.queue_position_quality ?? "unavailable";
      this.tabs = { ...this.tabs };
      if (runId === this.currentRun) {
        this.queuePosition = current.queuePosition;
        this.queuePositionQuality = current.queuePositionQuality;
      }
    } catch (error) {
      if (generation !== this.#queuePollGeneration || runId !== this.currentRun) return;
      const status = refusalStatus(error);
      const current = this.tabs[runId];
      if (status === undefined || current?.runState !== "queued") return;
      this.stopQueuePoll();
      current.queuePollRefused = true;
      this.queuePosition = current.queuePosition = null;
      this.queuePositionQuality = current.queuePositionQuality = "unavailable";
      this.errorText = this.retryMessage(this.messages.queueRefused, status);
    } finally {
      this.#queuePollInflight = false;
    }
  }

  /** Stop the queue poll without touching event sources. */
  private stopQueuePoll(): void {
    if (this.#queuePollTimer !== null) {
      clearInterval(this.#queuePollTimer);
      this.#queuePollTimer = null;
    }
    this.#queuePollRunId = null;
    this.#queuePollGeneration++;
    if (this.#visibilityListener && typeof document !== "undefined") {
      document.removeEventListener("visibilitychange", this.#visibilityListener);
      this.#visibilityListener = null;
    }
  }

  /** Start or reconcile the poll for the selected tab, and only that tab. */
  private syncQueuePoll(): void {
    if (this.#destroyed) return;
    const current = this.currentRun ? this.tabs[this.currentRun] : undefined;
    if (!current || current.queuePollRefused || current.runState !== "queued" || current.runId.startsWith("pending-")) {
      this.stopQueuePoll();
      return;
    }
    if (this.#queuePollRunId !== current.runId) {
      this.stopQueuePoll();
      this.#queuePollRunId = current.runId;
    }
    this.ensureVisibilityListener();
    this.scheduleQueuePoll();
  }

  private scheduleQueuePoll(): void {
    if (this.#queuePollTimer !== null || !this.#queuePollRunId) return;
    if (typeof document !== "undefined" && document.visibilityState === "hidden") return;
    const runId = this.#queuePollRunId;
    this.#queuePollTimer = setInterval(() => {
      void this.pollQueuePosition(runId);
    }, QUEUE_POSITION_POLL_INTERVAL_MS);
  }

  private ensureVisibilityListener(): void {
    if (this.#visibilityListener || typeof document === "undefined") return;
    if (typeof document.addEventListener !== "function") return;
    this.#visibilityListener = () => {
      if (document.visibilityState === "hidden") {
        if (this.#queuePollTimer !== null) {
          clearInterval(this.#queuePollTimer);
          this.#queuePollTimer = null;
        }
        return;
      }
      const current = this.currentRun;
      const tab = current ? this.tabs[current] : undefined;
      if (!current || !tab || tab.runState !== "queued") {
        this.syncQueuePoll();
        return;
      }
      if (this.#queuePollRunId !== current) this.syncQueuePoll();
      this.scheduleQueuePoll();
      void this.pollQueuePosition(current);
    };
    document.addEventListener("visibilitychange", this.#visibilityListener);
  }

  async loadGenerators(): Promise<void> {
    this.runState = "loading";
    try {
      this.generators = await this.api.get<GeneratorSummary[]>("/api/generators");
      if (this.generators.length > 0 && !this.selected) {
        await this.selectGenerator(this.generators[0].id);
      } else {
        this.runState = "idle";
      }
    } catch (error) {
      this.runState = "idle";
      throw error;
    }
  }

  async selectGenerator(id: string): Promise<void> {
    this.#selectionController?.abort();
    const controller = new AbortController();
    const version = ++this.#selectionVersion;
    this.#selectionController = controller;
    this.selected = id;
    this.runState = "loading";
    try {
      const detail = await this.api.get<GeneratorDetail>(
        `/api/generators/${encodeURIComponent(id)}`,
        controller.signal,
      );
      if (version !== this.#selectionVersion) return;
      this.detail = detail;
      this.values = {};
      this.showForm();
      await this.refreshActiveFields();
      if (version === this.#selectionVersion && !this.currentRun) this.runState = "idle";
    } catch (error) {
      if (error instanceof DOMException && error.name === "AbortError") return;
      if (version === this.#selectionVersion) this.runState = "idle";
      throw error;
    } finally {
      if (this.#selectionController === controller) this.#selectionController = null;
    }
  }

  async refreshActiveFields(): Promise<void> {
    const version = ++this.#fieldVersion;
    const values = { ...this.values };
    const fields: InputField[] = [];
    for (const stage of this.detail?.inputs?.stages || []) {
      if (!(await evalWhen(stage.when || undefined, { inputs: values }))) continue;
      fields.push(...stage.fields);
      for (const field of stage.fields) {
        if (values[field.id] === undefined && field.default !== undefined && field.default !== null) {
          values[field.id] = field.default;
        }
      }
    }
    if (version !== this.#fieldVersion) return;
    this.activeFields = fields;
    this.values = values;
  }

  setValue(id: string, value: unknown): void {
    this.values = { ...this.values, [id]: value };
    this.persistView();
    void this.withError(() => this.refreshActiveFields());
  }

  async setFileValue(id: string, file: File | undefined): Promise<void> {
    if (!file) {
      this.setValue(id, undefined);
      return;
    }
    validateFileInput(file);
    const bytes = new Uint8Array(await file.arrayBuffer());
    this.setValue(id, { name: file.name, content_base64: encodeBase64(bytes) });
  }

  /** Next-page cursor for history pagination, null when exhausted. */
  historyCursor = $state<string | null>(null);

  /**
   * History view generation, bumped by every refresh/filter change.
   * Responses carrying an older generation are discarded so a slow
   * stale fetch can never append old items or reinstall an old cursor
   * over the newer view (C08). Plain field, not reactive state: only
   * fetch logic reads it, never the template.
   */
  #historyGen = 0;

  /**
   * True while any history page fetch is in flight. Concurrent Load more
   * presses for the same generation reuse the running fetch instead of
   * firing the same cursor twice and appending duplicates.
   */
  historyLoading = $state(false);

  /** Generations with a fetch currently in flight (dup-press guard). */
  #historyInflightGens = new Set<number>();

  /** Fetch one newest-first history page and append it. */
  async fetchHistoryPage(): Promise<void> {
    const gen = this.#historyGen;
    if (this.#historyInflightGens.has(gen)) return;
    this.#historyInflightGens.add(gen);
    this.historyLoading = true;
    try {
      const query = this.historyState ? { state: this.historyState } : undefined;
      const cursor = this.historyCursor ?? undefined;
      const response = await this.api.listRuns({
        ...query,
        cursor,
        limit: 200,
        order: "desc",
      });
      // Stale generation: a newer refresh/filter owns the view now.
      // Discard items AND cursor alike.
      if (gen !== this.#historyGen) return;
      this.runs = [...this.runs, ...(response.items || [])];
      this.historyCursor = response.next_cursor ?? null;
      this.historyHasMore = this.historyCursor !== null;
    } finally {
      this.#historyInflightGens.delete(gen);
      if (this.#historyInflightGens.size === 0) this.historyLoading = false;
    }
  }

  async refreshRuns(): Promise<void> {
    // Newest-first pages from the server: recent runs can never fall out
    // of a capped fetch window, and Load more advances a real cursor
    // instead of only raising a display count (B12). The generation bump
    // retires in-flight fetches, and the fetch below always runs (never
    // dropped as "already loading") so the first page is restored (C08).
    this.#historyGen++;
    this.runs = [];
    this.historyCursor = null;
    this.historyLimit = 20;
    await this.fetchHistoryPage();
  }

  setHistoryFilter(state: string): void {
    this.historyState = state;
    this.historyLimit = 20;
    void this.withError(() => this.refreshRuns());
  }

  /** Reveal more history, fetching the next page when the fetched entries run out. */
  async loadMoreHistory(): Promise<void> {
    if (this.historyLimit < this.runs.length) {
      this.historyLimit += 20;
      return;
    }
    if (this.historyCursor === null) return;
    await this.withError(() => this.fetchHistoryPage());
    this.historyLimit += 20;
  }

  /** Fork the selected run from its latest snapshot sequence. */
  async forkCurrentRun(): Promise<void> {
    const tab = this.currentTab();
    if (!tab || tab.pendingAction || tab.runId.startsWith("pending-") || tab.lastSnapshotSeq === 0) return;
    tab.pendingAction = "starting";
    const op = randomId();
    tab.pendingOp = op;
    this.saveCurrentView();
    try {
      const snapshot = await this.api.forkRun(tab.runId, tab.lastSnapshotSeq, randomId());
      this.applySnapshot(snapshot);
      this.selectTab(snapshot.run_id);
      void this.withError(() => this.refreshRuns());
    } finally {
      if (tab.pendingOp === op) {
        tab.pendingAction = null;
        tab.pendingOp = null;
        if (this.currentRun === tab.runId) this.pendingAction = null;
      }
    }
  }

  /** Continue the selected terminally failed run into a verified child run. */
  async continueCurrentRun(): Promise<void> {
    const tab = this.currentTab();
    if (!tab || tab.pendingAction || tab.runId.startsWith("pending-") || tab.lastSnapshotSeq === 0) return;
    // Defense in depth: only a failed run may be continued, even if a button
    // or a script tries to invoke this outside the terminal failed view.
    if (tab.runState !== "failed" || this.runState !== "failed") return;
    // A lost response or a failed admission must not mint a second child:
    // every retry of this continuation replays the same idempotency key.
    if (!tab.continueKey) {
      tab.continueKey = randomId();
      this.tabs = { ...this.tabs };
    }
    tab.pendingAction = "starting";
    const op = randomId();
    tab.pendingOp = op;
    this.saveCurrentView();
    try {
      const snapshot = await this.api.continueRun(tab.runId, tab.continueKey);
      this.applySnapshot(snapshot);
      this.selectTab(snapshot.run_id);
      void this.withError(() => this.refreshRuns());
    } finally {
      if (tab.pendingOp === op) {
        tab.pendingAction = null;
        tab.pendingOp = null;
        if (this.currentRun === tab.runId) this.pendingAction = null;
      }
    }
  }

  async openRun(runId: string): Promise<void> {
    const snapshot = await this.api.get<RunSnapshot>(`/api/runs/${encodeURIComponent(runId)}`, AbortSignal.timeout(RUN_READ_TIMEOUT_MS));
    this.applySnapshot(snapshot);
    this.selectTab(runId);
  }

  selectTab(runId: string): void {
    if (this.#destroyed) return;
    if (!this.tabs[runId]) return;
    const previous = this.currentRun;
    this.saveCurrentView();
    this.currentRun = runId;
    if (previous !== runId || this.#feedback.snapshot !== "pending") this.errorText = "";
    delete this.tabs[runId].queuePollRefused;
    this.restoreView(this.tabs[runId]);
    if (previous && previous !== runId) {
      this.#closeEventSource(previous);
    }
    if (runId.startsWith("pending-")) {
      // Pending starts are browser-local operations, not run resources: never
      // put their placeholder id in the URL or query the server for it.
      writeHashRunId(null);
      this.persistView();
      this.syncQueuePoll();
      return;
    }
    this.ensureSubscribed(runId);
    writeHashRunId(runId);
    this.persistView();
    // The newly visible tab may have missed events while backgrounded; resync its state.
    void this.#refreshView(runId);
    this.syncQueuePoll();
  }

  closeTab(runId: string): void {
    this.#closeEventSource(runId);
    const closing = this.tabs[runId];
    if (closing?.runId.startsWith("pending-") && closing.startKey && !closing.pendingAction) {
      removePendingStart(closing.startKey);
    }
    delete this.tabs[runId];
    this.tabOrder = this.tabOrder.filter((id) => id !== runId);
    if (this.currentRun === runId) {
      const neighbor = this.tabOrder[this.tabOrder.length - 1];
      if (neighbor && this.tabs[neighbor]) {
        this.errorText = "";
        this.currentRun = neighbor;
        this.restoreView(this.tabs[neighbor]);
        if (neighbor.startsWith("pending-")) {
          writeHashRunId(null);
        } else {
          this.ensureSubscribed(neighbor);
          writeHashRunId(neighbor);
          // The neighbor may have missed events while backgrounded; resync its state.
          void this.#refreshView(neighbor);
        }
      } else {
        this.showForm();
      }
    }
    this.persistView();
    this.syncQueuePoll();
  }

  /** Leave the current tab open and return to the generator form. */
  showForm(): void {
    this.saveCurrentView();
    // No tab is visible; background streams have no consumer until a tab is selected.
    this.#closeEventSource();
    this.currentRun = "";
    this.runState = "idle";
    this.artifacts = [];
    this.question = null;
    this.confirm = null;
    this.queuePosition = null;
    this.queuePositionQuality = "unavailable";
    this.queuedAt = null;
    this.pendingAction = null;
    // During initial restore the URL deep link owns the hash; clearing it
    // here would lose `#/runs/<id>` before it is opened (C02).
    if (!this.#restoring) writeHashRunId(null);
    this.persistView();
    this.syncQueuePoll();
  }

  async startRun(overrideInputs?: Record<string, unknown>): Promise<void> {
    const generatorId = this.selected || this.generators[0]?.id;
    if (!generatorId) return;
    this.saveCurrentView();
    this.errorText = "";
    const inputs = overrideInputs ? { ...overrideInputs } : this.#collectInputs();
    const packageSha256 = this.detail?.generator?.id === generatorId ? this.detail.package_sha256 : null;
    if (!packageSha256 || !/^[0-9a-f]{64}$/.test(packageSha256)) {
      throw new Error("The loaded generator package identity is unavailable. Reload the generator before starting.");
    }
    // Each user gesture gets a fresh operation id. Retries of the same
    // gesture reuse it; an identical later gesture must start a new run.
    const startKey = randomId();
    if (!savePendingStart({ startKey, generatorId, inputs, packageSha256 })) {
      throw new Error("This start cannot be safely retried because its pending operation could not be saved in this session.");
    }
    const tab = emptyTab("", generatorId, this.generators.find((candidate) => candidate.id === generatorId)?.name || generatorId);
    tab.pendingAction = "starting";
    tab.startKey = startKey;
    tab.pendingPackageSha256 = packageSha256;
    // Publish an optimistic placeholder so the new tab is visible immediately.
    const placeholderId = `pending-${startKey.slice(0, 12)}`;
    tab.runId = placeholderId;
    this.tabs = { ...this.tabs, [placeholderId]: tab };
    this.tabOrder = [...this.tabOrder, placeholderId];
    if (this.currentRun) this.#closeEventSource(this.currentRun);
    this.currentRun = placeholderId;
    this.restoreView(tab);
    this.runState = "running";
    const pendingTab = this.tabs[placeholderId];
    if (pendingTab) pendingTab.pendingInputs = inputs;
    try {
      const response = await this.retryPendingStart(generatorId, inputs, startKey, packageSha256);
      removePendingStart(startKey);
      const started = this.tabs[placeholderId];
      if (started) {
        // The start request settled; progress now arrives via snapshots and
        // events, so the optimistic placeholder must not block actions.
        started.pendingAction = null;
        started.pendingInputs = null;
        started.pendingPackageSha256 = null;
      }
      if (this.currentRun === placeholderId) {
        this.pendingAction = null;
      }
      this.adoptTab(placeholderId, response);
      this.applySnapshot(response);
      this.selectTab(response.run_id);
      void this.withError(() => this.refreshRuns());
    } catch (error) {
      // Keep the placeholder with its startKey so an ambiguous failure
      // (server created the run but the response was lost) retries with the
      // same idempotency key instead of starting a duplicate run (C06).
      const failed = this.tabs[placeholderId];
      if (failed) {
        failed.pendingAction = null;
        failed.startKey = startKey;
        failed.pendingInputs = inputs;
        failed.pendingPackageSha256 = packageSha256;
      }
      if (this.currentRun === placeholderId) this.pendingAction = null;
      throw error;
    }
  }

  /** Placeholder tab id whose start failed but keeps its idempotency key. */
  failedPlaceholderId(): string | null {
    const tab = this.currentTab();
    if (
      tab &&
      tab.runId.startsWith("pending-") &&
      tab.startKey &&
      tab.pendingInputs &&
      tab.pendingPackageSha256 &&
      !tab.pendingAction
    ) {
      return tab.runId;
    }
    return null;
  }

  /** Retry a failed placeholder start with its original key and inputs. */
  async retryFailedStart(placeholderId: string): Promise<void> {
    const tab = this.tabs[placeholderId];
    if (!tab || !tab.startKey || !tab.pendingInputs || !tab.pendingPackageSha256) return;
    tab.pendingAction = "starting";
    try {
      const response = await this.retryPendingStart(
        tab.generatorId,
        tab.pendingInputs,
        tab.startKey,
        tab.pendingPackageSha256,
      );
      removePendingStart(tab.startKey);
      tab.pendingAction = null;
      tab.pendingInputs = null;
      tab.pendingPackageSha256 = null;
      this.adoptTab(placeholderId, response);
      this.applySnapshot(response);
      this.selectTab(response.run_id);
      void this.withError(() => this.refreshRuns());
    } catch (error) {
      const failed = this.tabs[placeholderId];
      if (failed) failed.pendingAction = null;
      throw error;
    }
  }

  /**
   * Reuses the placeholder's idempotency key so a retry of the same start
   * operation converges to one run even when the first response was lost.
   * A genuinely new run must call startRun for a fresh key (C06).
   */
  async retryPendingStart(
    generatorId: string,
    inputs: Record<string, unknown>,
    startKey: string,
    packageSha256: string,
  ): Promise<RunSnapshot> {
    return this.api.startRun<RunSnapshot>(
      { generator_id: generatorId, inputs },
      packageSha256,
      startKey,
    );
  }

  /** Guard a tab snapshot mutation with operation ownership and version tracking. */
  private beginTabOp(tab: RunTab, action: PendingAction): { op: string; version: number } {
    tab.pendingAction = action;
    this.pendingAction = action;
    const op = randomId();
    tab.pendingOp = op;
    tab.snapshotVersion += 1;
    return { op, version: tab.snapshotVersion };
  }

  /** Release a tab operation started by {@link beginTabOp} when it still owns the tab. */
  private endTabOp(tab: RunTab, op: string): void {
    if (tab.pendingOp === op) {
      tab.pendingAction = null;
      tab.pendingOp = null;
      if (this.currentRun === tab.runId) this.pendingAction = null;
    }
  }

  async answerQuestion(urlChoices: Record<string, unknown> = {}): Promise<void> {
    const tab = this.currentTab();
    if (!tab || !this.question || tab.pendingAction) return;
    const { id, fields } = this.question;
    const formValues = Object.fromEntries(fields.map((field) => {
      const value = this.values[`question:${field.id}`];
      return [field.id, value === undefined ? field.default : value];
    }));
    const values = { ...formValues, ...urlChoices };
    const { op, version } = this.beginTabOp(tab, "answering");
    try {
      const key = await sha256Hex(canonicalJson({ run: tab.runId, question: id, values }));
      const snapshot = await this.api.put<RunSnapshot>(
        `/api/runs/${encodeURIComponent(tab.runId)}/questions/${encodeURIComponent(id)}`,
        { values },
        key,
      );
      if (version !== tab.snapshotVersion) return;
      this.applySnapshot(snapshot);
    } finally {
      this.endTabOp(tab, op);
    }
  }

  async decideConfirmation(decision: "approve" | "deny"): Promise<void> {
    const tab = this.currentTab();
    if (!tab || !this.confirm || tab.pendingAction) return;
    // Unknown-scope approve is disabled in ConfirmPanel; deny stays enabled
    // (deny is always safe). A UI bypass is impossible: the server only
    // accepts the pending confirm.id it minted with a valid scope, so a
    // forged or unknown-scope id fails as Conflict server-side (Q1).
    const action = decision === "approve" ? "approving" : "denying";
    const key = await sha256Hex(canonicalJson({ run: tab.runId, confirmation: this.confirm.id, decision }));
    const { op, version } = this.beginTabOp(tab, action);
    try {
      const snapshot = await this.api.put<RunSnapshot>(
        `/api/runs/${encodeURIComponent(tab.runId)}/confirmations/${encodeURIComponent(this.confirm.id)}`,
        { decision },
        key,
      );
      if (version !== tab.snapshotVersion) return;
      this.applySnapshot(snapshot);
    } finally {
      this.endTabOp(tab, op);
    }
  }

  async cancelRun(): Promise<void> {
    const tab = this.currentTab();
    if (!tab || tab.pendingAction || !isActive(tab.runState)) return;
    const { op, version } = this.beginTabOp(tab, "canceling");
    if (!tab.cancelKey) {
      tab.cancelKey = randomId();
      this.tabs = { ...this.tabs };
    }
    const controller = new AbortController();
    this.#cancelController = controller;
    const timeout = setTimeout(() => controller.abort(), CANCEL_REQUEST_TIMEOUT_MS);
    try {
      const snapshot = await this.api.post<RunSnapshot>(
        `/api/runs/${encodeURIComponent(tab.runId)}:cancel`,
        {},
        tab.cancelKey,
        controller.signal,
      );
      if (version !== tab.snapshotVersion) return;
      this.applySnapshot(snapshot);
    } catch (error) {
      if (controller.signal.aborted) {
        throw new Error("The cancellation request timed out.");
      }
      throw error;
    } finally {
      clearTimeout(timeout);
      if (this.#cancelController === controller) this.#cancelController = null;
      this.endTabOp(tab, op);
    }
  }

  async withError(task: () => Promise<void>): Promise<void> {
    this.errorText = "";
    try {
      await task();
    } catch (error) {
      this.errorText = error instanceof Error ? error.message : String(error);
    }
  }

  dismissError(): void {
    this.errorText = "";
  }

  resetRun(): void {
    this.showForm();
    this.errorText = "";
  }

  refreshRun(runId: string): Promise<void> {
    if (!this.tabs[runId]) return Promise.resolve();
    const pending = this.#refreshes.get(runId);
    if (pending) { pending.again = true; return pending.promise; }
    const entry = { again: false, promise: Promise.resolve() };
    entry.promise = Promise.resolve().then(async () => {
      let previousGetFailed = false;
      try {
        do {
          entry.again = false;
          const tab = this.tabs[runId];
          if (this.#destroyed || !tab) return;
          const version = ++tab.snapshotVersion;
          let snapshot: RunSnapshot;
          try {
            snapshot = await this.api.get<RunSnapshot>(`/api/runs/${encodeURIComponent(runId)}`, AbortSignal.timeout(RUN_READ_TIMEOUT_MS));
          } catch (error) {
            // Serve queued demand once, even if more events arrive during recovery.
            if (!entry.again || previousGetFailed || refusalStatus(error) !== undefined) throw error;
            previousGetFailed = true;
            continue;
          }
          previousGetFailed = false;
          const current = this.tabs[runId];
          if (current && version === current.snapshotVersion) this.applySnapshot(snapshot);
        } while (entry.again);
      } finally { this.#refreshes.delete(runId); }
    });
    this.#refreshes.set(runId, entry);
    return entry.promise;
  }

  applySnapshot(snapshot: RunSnapshot): void {
    if (this.#destroyed) return;
    let tab = this.tabs[snapshot.run_id];
    if (!tab) {
      // Snapshots always carry generator_id; a snapshot without one is a
      // server bug, never something to guess from the run id (C03).
      const generatorId = snapshot.generator_id;
      if (!generatorId) {
        throw new Error(`snapshot for run ${snapshot.run_id} omits generator_id`);
      }
      tab = emptyTab(
        snapshot.run_id,
        generatorId,
        this.generators.find((candidate) => candidate.id === generatorId)?.name || generatorId,
      );
      this.tabs = { ...this.tabs, [snapshot.run_id]: tab };
      this.tabOrder = [...this.tabOrder, snapshot.run_id];
    }
    if (snapshot.seq < tab.lastSnapshotSeq) return;
    tab.lastSnapshotSeq = Math.max(tab.lastSnapshotSeq, snapshot.seq);
    tab.runState = snapshot.state;
    tab.artifacts = snapshot.artifacts?.artifacts || [];
    tab.question = snapshot.question || null;
    tab.confirm = snapshot.confirm || null;
    tab.queuePosition = snapshot.queue_position ?? null;
    tab.queuePositionQuality = snapshot.queue_position_quality ?? "unavailable";
    tab.queuedAt = snapshot.queued_at ?? null;
    this.tabs = { ...this.tabs };
    if (snapshot.run_id === this.currentRun) {
      if (this.#feedback.snapshot === "failed") this.dismissError();
      // Even at the same sequence a requeue supersedes an outstanding poll.
      this.#queuePollGeneration++;
      this.restoreView(tab);
    }
    const source = this.#sources.get(snapshot.run_id);
    if (snapshot.run_id === this.currentRun && !isActive(snapshot.state) &&
        source && tab.lastStreamSeq < snapshot.seq) {
      // A settled snapshot supplies a target, not the missing journal entries.
      boundReplay(source);
    } else if (!isActive(snapshot.state) || snapshot.run_id !== this.currentRun) {
      this.#closeEventSource(snapshot.run_id);
    } else if (!snapshot.run_id.startsWith("pending-")) {
      // A resumed run needs a live subscription, not a timed terminal replay.
      if (source?.deadline !== undefined) this.#closeEventSource(snapshot.run_id);
      this.ensureSubscribed(snapshot.run_id);
    }
    this.syncQueuePoll();
  }

  get logState(): "loading" | "incomplete" | null {
    const tab = this.currentTab();
    if (!tab || isActive(tab.runState) || tab.lastStreamSeq >= tab.lastSnapshotSeq) return null;
    return this.#sources.has(tab.runId) ? "loading" : "incomplete";
  }

  resumeLog(): void {
    if (this.currentRun && this.logState === "incomplete") this.ensureSubscribed(this.currentRun);
  }

  subscribe(runId: string): void {
    this.ensureSubscribed(runId);
  }

  ensureSubscribed(runId: string): void {
    if (this.#destroyed) return;
    const tab = this.tabs[runId];
    if (!tab || this.#sources.get(runId)) return;
    const settled = !isActive(tab.runState);
    if (settled && (runId !== this.currentRun || tab.lastStreamSeq >= tab.lastSnapshotSeq)) return;
    // Fetch-based SSE: EventSource cannot send the Authorization header an
    // authenticated instance requires, so the stream is read from the
    // response body and resumes with Last-Event-ID after a reconnect.
    const controller = new AbortController();
    const source: RunSource = { controller, close: () => {
      clearTimeout(source.deadline);
      controller.abort();
      if (this.currentRun === runId && this.#feedback.snapshot === "pending") this.errorText = "";
    } };
    if (settled) boundReplay(source);
    delete tab.logRefusal;
    this.#sources.set(runId, source);
    void this.#readRunEvents(runId, source);
  }

  async #readRunEvents(runId: string, source: RunSource): Promise<void> {
    const { controller } = source;
    let owesReplay = false;
    try {
      for (let first = true; !controller.signal.aborted; first = false) {
        const tab = this.tabs[runId];
        if (!tab || (!first && !isActive(tab.runState) && !owesReplay)) break;
        const replay: boolean = owesReplay;
        owesReplay = false;
        // Resume from the last stream position, not the last retained event:
        // the window is trimmed for display and its tail is not the cursor.
        const last = tab.lastStreamSeq;
        try {
          const response = await this.api.events(runId, last || undefined, controller.signal);
          if (controller.signal.aborted) return;
          const reader = response.body?.getReader();
          if (!reader) throw new Error("The run event stream is not readable.");
          // Start snapshot synchronization immediately without holding the
          // event reader behind a slow snapshot response.
          if (isActive(tab.runState)) void this.#refreshView(runId);
          const cancel = () => { void reader.cancel().catch(() => {}); };
          controller.signal.addEventListener("abort", cancel, { once: true });
          const decoder = new TextDecoder("utf-8", { ignoreBOM: true });
          const parser = new SseParser();
          let interrupted = false;
          try {
            read: while (!controller.signal.aborted) {
              const { done, value } = await reader.read();
              if (done || controller.signal.aborted) break;
              const frames = parser.push(decoder.decode(value, { stream: true }));
              for (const frame of frames) {
                try {
                  const event = JSON.parse(frame.data) as RunEvent;
                  // End markers replace EOF; neither is a journal position.
                  if (event.kind === "lagged" || event.kind === "stream_error") {
                    interrupted = event.kind === "stream_error";
                    // The open GET may have settled before this marker. Allow
                    // one replay, but never chain replays after settlement.
                    owesReplay = !interrupted && (isActive(tab.runState) || !replay);
                    break read;
                  }
                  if (event.kind !== "shutdown" && (typeof event.kind !== "string" || !event.kind ||
                      !Number.isSafeInteger(event.seq) || event.seq <= 0)) {
                    interrupted = true;
                    break read;
                  }
                  this.#applyEvent(runId, event);
                  if (source.deadline !== undefined && tab.lastStreamSeq >= tab.lastSnapshotSeq) break read;
                } catch {
                  // A later frame must not move the replay cursor past a broken record.
                  interrupted = true;
                  break read;
                }
              }
            }
          } finally {
            controller.signal.removeEventListener("abort", cancel);
            if (!controller.signal.aborted) cancel();
            reader.releaseLock();
          }
          if (controller.signal.aborted) return;
          if (source.deadline === undefined) {
            // A coalesced GET must not consume the terminal replay window.
            const refresh = this.#refreshView(runId, interrupted);
            if (!owesReplay) await refresh;
          }
        } catch (error) {
          if (controller.signal.aborted) return;
          // A refusal the server keeps returning stops the loop and says why; a
          // dropped connection reconnects silently from the last stream position.
          const status = refusalStatus(error);
          if (status !== undefined) {
            if (runId === this.currentRun) {
              const reason = this.retryMessage(this.messages.streamRefused, status);
              if (isActive(tab.runState)) this.errorText = reason;
              else tab.logRefusal = reason;
            }
            return;
          }
        }
        const current = this.tabs[runId];
        if (!current || controller.signal.aborted) break;
        // Only the lagged connection owes a replay. A settled replay never retries.
        if (!isActive(current.runState) && !owesReplay) break;
        await new Promise<void>((resolve) => {
          const finish = (): void => { clearTimeout(timer); controller.signal.removeEventListener("abort", finish); resolve(); };
          const timer = setTimeout(finish, 1500);
          controller.signal.addEventListener("abort", finish, { once: true });
        });
      }
    } finally {
      if (this.#sources.get(runId) === source) this.#closeEventSource(runId);
    }
  }

  private retryMessage(template: string, status?: number): string {
    return status === 401 ? this.messages.tokenRequired
      : template.replace("{status}", status === undefined ? "" : ` (${status})`);
  }

  currentTab(): RunTab | null {
    return this.currentRun ? this.tabs[this.currentRun] || null : null;
  }

  #collectInputs(): Record<string, unknown> {
    return Object.fromEntries(this.activeFields.flatMap((field) => {
      const value = this.values[field.id];
      return value === undefined || (Array.isArray(value) && value.length === 0 && !field.required) ? [] : [[field.id, value]];
    }));
  }

  #applyEvent(runId: string, event: RunEvent): void {
    const tab = this.tabs[runId];
    if (!tab) return;
    if (event.kind === "shutdown") {
      void this.#refreshView(runId);
      return;
    }
    if (event.seq <= tab.lastStreamSeq) return;
    // Progress folds from every event, including the ones the display window
    // later drops, so the aggregate and the window are updated separately.
    applyNodeProgress(tab.nodeProgressState, event);
    const events = [...tab.events, event];
    if (events.length > MAX_RETAINED_EVENTS) {
      events.shift();
      tab.eventsTrimmed = true;
    }
    tab.events = events;
    tab.lastSnapshotSeq = Math.max(tab.lastSnapshotSeq, event.seq);
    tab.lastStreamSeq = event.seq;
    this.tabs = { ...this.tabs };
    // Historical frames still contribute to progress but cannot revise a settled view.
    if (!isActive(tab.runState)) return;
    if (runId === this.currentRun && event.kind === "run_error") {
      const data = record(event.data);
      this.errorText = typeof data.error === "string" ? data.error : JSON.stringify(data);
    }
    if (["run_finished", "run_error", "run_canceled", "run_interrupted"].includes(event.kind)) {
      const data = record(event.data);
      tab.runState = event.kind === "run_canceled" ? "canceled" : event.kind === "run_interrupted" ? "interrupted" : event.kind === "run_error" ? "failed" : data.status === "success" ? "succeeded" : "failed";
      if (runId === this.currentRun) this.restoreView(tab);
      this.syncQueuePoll();
      void this.#syncSnapshot(runId);
    } else if (event.kind === "run_waiting" || event.kind === "confirm_request") {
      // Prompts may be redacted and the stream can stay silent until answered.
      void this.#syncSnapshot(runId);
    } else if (["run_queued", "run_started", "run_resumed"].includes(event.kind)) {
      void this.#refreshView(runId);
    }
  }

  async #refreshView(runId: string, interrupted = false): Promise<void> {
    const signal = this.#sources.get(runId)?.controller.signal;
    const current = () => !this.#destroyed && !signal?.aborted && this.currentRun === runId;
    const pending = interrupted && current() ? { snapshot: "pending" as const, text: this.messages.streamResync } : null;
    if (pending) this.#feedback = pending;
    try {
      await this.refreshRun(runId);
      if (current() && this.#feedback === pending) this.dismissError();
    } catch (error) {
      if (current() && (interrupted ? this.#feedback === pending : !this.errorText)) {
        this.#snapshotFailed(httpStatus(error));
      }
    }
  }

  #snapshotFailed(status?: number): void {
    this.#feedback = { snapshot: "failed", text: this.retryMessage(this.messages.snapshotFailed, status) };
  }

  async #syncSnapshot(runId: string): Promise<void> {
    if (runId !== this.currentRun) return;
    // A coalesced GET started before the transition must not restore the old view.
    this.tabs[runId].snapshotVersion++;
    const generation = ++this.#viewGeneration;
    const current = () => !this.#destroyed && this.currentRun === runId &&
      generation === this.#viewGeneration && this.tabs[runId];
    for (let attempt = 0; current(); attempt++) {
      try {
        await this.refreshRun(runId);
        return;
      } catch (error) {
        if (!current()) return;
        const status = refusalStatus(error);
        if (status !== undefined || attempt === 4) {
          this.#snapshotFailed(status);
          return;
        }
      }
      await new Promise(resolve => setTimeout(resolve, 500 * 2 ** attempt));
    }
  }

  #closeEventSource(runId?: string): void {
    if (runId) {
      this.#sources.get(runId)?.close();
      this.#sources.delete(runId);
      return;
    }
    for (const source of this.#sources.values()) source.close();
    this.#sources.clear();
  }

  /** Persist the workspace screen so a revisit restores tabs and selection. */
  private persistView(): void {
    if (this.#restoring || typeof localStorage === "undefined") return;
    try {
      const tabOrder = this.tabOrder
        .filter((id) => !id.startsWith("pending-"))
        .slice(-MAX_PERSISTED_TABS);
      const currentRun = tabOrder.includes(this.currentRun) ? this.currentRun : "";
      localStorage.setItem(VIEW_STORAGE_KEY, encodeView({
        version: VIEW_STATE_VERSION,
        selected: this.selected,
        tabOrder,
        currentRun,
      }));
    } catch {
      // Storage may be unavailable or full; the workspace still works for this session.
    }
  }

  /** Restore retry operations using their original identity, never a refreshed detail hash. */
  private restorePendingStarts(): void {
    for (const operation of loadPendingStarts()) {
      const placeholderId = `pending-${operation.startKey.slice(0, 12)}`;
      if (this.tabs[placeholderId]) continue;
      const generatorName = this.generators.find((item) => item.id === operation.generatorId)?.name || operation.generatorId;
      const tab = emptyTab(placeholderId, operation.generatorId, generatorName);
      tab.startKey = operation.startKey;
      tab.pendingInputs = operation.inputs;
      tab.pendingPackageSha256 = operation.packageSha256;
      this.tabs = { ...this.tabs, [placeholderId]: tab };
      this.tabOrder = [...this.tabOrder, placeholderId];
    }
    if (!this.currentRun) {
      const pending = this.tabOrder.filter((runId) => runId.startsWith("pending-"));
      const latest = pending[pending.length - 1];
      if (latest && this.tabs[latest]) {
        this.currentRun = latest;
        this.restoreView(this.tabs[latest]);
      }
    }
  }

  /** Reopen the persisted screen. Runs are shared, so only existing runs are restored. */
  private async restorePersistedView(): Promise<void> {
    let raw: string | null = null;
    try {
      raw = localStorage.getItem(VIEW_STORAGE_KEY);
    } catch {
      return;
    }
    const persisted = decodeView(raw);
    if (!persisted) return;
    if (
      persisted.selected &&
      persisted.selected !== this.selected &&
      this.generators.some((generator) => generator.id === persisted.selected)
    ) {
      await this.selectGenerator(persisted.selected);
    }
    // Restore each saved tab by direct snapshot fetch so tabs outside the
    // first history page still come back; skip runs that are gone.
    const pending = persisted.tabOrder.filter((runId) =>
      !(this.tabs as Record<string, RunTab | undefined>)[runId]
    );
    const snapshots = await Promise.all(pending.map(async (runId) => {
      try {
        return await this.api.get<RunSnapshot>(`/api/runs/${encodeURIComponent(runId)}`);
      } catch {
        // The run was removed or is unreadable; skip it and continue with the rest.
        return null;
      }
    }));
    for (const snapshot of snapshots) {
      if (snapshot) this.applySnapshot(snapshot);
    }
    if (!readHashRunId() && persisted.currentRun && this.tabs[persisted.currentRun]) {
      this.selectTab(persisted.currentRun);
    }
    // Rewrite the payload in the current shape.
    this.persistView();
  }

  /** Persist the selected view back into its tab, including question answers. */
  private saveCurrentView(): void {
    const tab = this.currentRun ? this.tabs[this.currentRun] : undefined;
    if (!tab) return;
    tab.runState = this.runState;
    tab.artifacts = this.artifacts;
    tab.question = this.question;
    tab.confirm = this.confirm;
    tab.queuePosition = this.queuePosition;
    tab.queuePositionQuality = this.queuePositionQuality;
    tab.queuedAt = this.queuedAt;
    tab.pendingAction = this.pendingAction;
    tab.answers = Object.fromEntries(
      Object.entries(this.values).filter(([key]) => key.startsWith("question:")),
    );
    this.tabs = { ...this.tabs };
  }

  /** Mirror a tab into the selected top-level view fields. */
  private restoreView(tab: RunTab): void {
    // Selection and accepted snapshots (even at equal sequence) supersede recovery.
    this.#viewGeneration++;
    this.runState = tab.runState;
    this.artifacts = tab.artifacts;
    this.question = tab.question;
    this.confirm = tab.confirm;
    this.queuePosition = tab.queuePosition;
    this.queuePositionQuality = tab.queuePositionQuality;
    this.queuedAt = tab.queuedAt;
    this.pendingAction = tab.pendingAction;
    const formValues = Object.fromEntries(
      Object.entries(this.values).filter(([key]) => !key.startsWith("question:")),
    );
    this.values = { ...formValues, ...tab.answers };
  }

  /** Replace the optimistic placeholder tab with the real run id. */
  private adoptTab(placeholderId: string, snapshot: RunSnapshot): void {
    const placeholder = this.tabs[placeholderId];
    delete this.tabs[placeholderId];
    this.tabOrder = this.tabOrder.filter((id) => id !== placeholderId);
    this.#closeEventSource(placeholderId);
    if (placeholder) {
      placeholder.runId = snapshot.run_id;
      placeholder.startKey = null;
      this.tabs = { ...this.tabs, [snapshot.run_id]: placeholder };
      this.tabOrder = [...this.tabOrder, snapshot.run_id];
    }
    if (this.currentRun === placeholderId) this.currentRun = snapshot.run_id;
  }
}

function isActive(state: RunStatus | "idle" | "loading"): boolean {
  return state === "queued" || state === "running" || state === "waiting" || state === "confirming" || state === "cancel_requested";
}

function canonicalJson(value: unknown): string {
  return JSON.stringify(sortValue(value));
}

function sortValue(value: unknown): unknown {
  if (Array.isArray(value)) return value.map(sortValue);
  if (value !== null && typeof value === "object") {
    return Object.fromEntries(
      Object.entries(value as Record<string, unknown>)
        .sort(([left], [right]) => (left < right ? -1 : left > right ? 1 : 0))
        .map(([key, entry]) => [key, sortValue(entry)]),
    );
  }
  return value;
}

async function sha256Hex(text: string): Promise<string> {
  const digest = await crypto.subtle.digest("SHA-256", new TextEncoder().encode(text));
  return Array.from(new Uint8Array(digest))
    .map((byte) => byte.toString(16).padStart(2, "0"))
    .join("");
}

function randomId(): string {
  if (typeof crypto !== "undefined" && "randomUUID" in crypto) return crypto.randomUUID();
  return `key-${Date.now()}-${Math.floor(Math.random() * 0xffffffff).toString(16)}`;
}

function readHashRunId(): string | null {
  if (typeof window === "undefined") return null;
  const hash = window.location.hash;
  if (!hash.startsWith(RUN_HASH_PREFIX)) return null;
  const runId = decodeURIComponent(hash.slice(RUN_HASH_PREFIX.length));
  return runId || null;
}

function writeHashRunId(runId: string | null): void {
  if (typeof window === "undefined" || typeof history === "undefined") return;
  const hash = runId ? `${RUN_HASH_PREFIX}${encodeURIComponent(runId)}` : "#";
  history.replaceState(null, "", hash);
}
