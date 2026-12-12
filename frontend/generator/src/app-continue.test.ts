import { render } from "svelte/server";
import { describe, expect, it, vi } from "vitest";
import type { GeneratorDetail, RunSnapshot } from "./api/client";
import App from "./App.svelte";
import { currentMessages } from "./messages";

const scenario = vi.hoisted(() => ({
  state: "failed",
  pendingAction: null as string | null,
  quality: "unavailable" as RunSnapshot["queue_position_quality"],
}));

vi.mock("./run-store.svelte", async (importOriginal) => {
  const actual = await importOriginal<typeof import("./run-store.svelte")>();
  class ScenarioStore extends actual.RunStore {
    constructor() {
      super();
      this.detail = {
        generator: { id: "demo", name: "Demo" },
        package_sha256: "a".repeat(64),
      } as unknown as GeneratorDetail;
      const snapshot: RunSnapshot = {
        run_id: "test",
        generator_id: "demo",
        seq: 1,
        state: scenario.state as RunSnapshot["state"],
        invalidation: null,
        queue_position: scenario.state === "queued" ? 3 : null,
        queue_position_quality: scenario.quality,
        priority: 0,
        labels: {},
        contract_sha256: null,
        metrics: null,
        parent_run_id: null,
        queued_at: null,
        step_summaries: {},
        unresolved_effect: false,
      };
      this.currentRun = "test";
      this.applySnapshot(snapshot);
      this.pendingAction = scenario.pendingAction as typeof this.pendingAction;
    }
  }
  return { ...actual, RunStore: ScenarioStore };
});

const messages = currentMessages("en");

function continueButton(body: string): string {
  const buttons = body.match(/<button\b[^>]*>[\s\S]*?<\/button>/g) ?? [];
  const button = buttons.find((candidate) => candidate.includes(messages.continueRun));
  expect(button, "the terminal actions must render a continue button").toBeDefined();
  return button!;
}

function forkButton(body: string): string {
  const buttons = body.match(/<button\b[^>]*>[\s\S]*?<\/button>/g) ?? [];
  const button = buttons.find((candidate) => candidate.includes(messages.forkRun));
  expect(button, "the terminal actions must render a fork button").toBeDefined();
  return button!;
}

describe("terminal continuation action", () => {
  it("offers Continue run for a failed run", () => {
    scenario.state = "failed";
    scenario.pendingAction = null;
    const body = render(App).body;
    expect(body).toContain('role="status"');
    expect(body).toContain(messages.logIncomplete);
    expect(body).toContain(`>${messages.resumeLog}</button>`);
    expect(body).not.toContain("queue-note");
    expect(continueButton(body)).not.toMatch(/\sdisabled(?:[\s=>])/);
    expect(continueButton(body)).toContain(`>${messages.continueRun}</button>`);
  });

  it.each(["succeeded", "canceled", "interrupted"] as const)(
    "disables Continue run with a reason for %s while keeping Fork",
    (state) => {
      scenario.state = state;
      scenario.pendingAction = null;
      const body = render(App).body;
      expect(continueButton(body)).toMatch(/\sdisabled(?:[\s=>])/);
      expect(continueButton(body)).toContain(messages.continueRunUnavailable);
      expect(forkButton(body)).not.toMatch(/\sdisabled(?:[\s=>])/);
    },
  );

  it("disables Continue run while another action is pending", () => {
    scenario.state = "failed";
    scenario.pendingAction = "starting";
    const body = render(App).body;
    expect(continueButton(body)).toMatch(/\sdisabled(?:[\s=>])/);
    expect(forkButton(body)).toMatch(/\sdisabled(?:[\s=>])/);
  });
});

describe("queue status", () => {
  it.each([
    ["exact", "Position 3 in queue", "#3"],
    ["estimated", "Estimated queue position: 3", "≈ #3"],
    ["unavailable", "Queue position unavailable", "#?"],
  ] as const)("shares the %s status with the tab without announcing the badge", (quality, label, badge) => {
    Object.assign(scenario, { state: "queued", pendingAction: null, quality });
    const body = render(App).body;
    const status = body.match(/<div role="status">([\s\S]*?)<\/div>/)?.[1];
    expect(status).toContain(`<p class="queue-note">${label}</p>`);
    expect(body).toContain(`role="group" aria-label="${messages.openRuns}"`);
    expect(body).not.toContain('role="tab"');
    expect(body).toMatch(/<button[^>]*run-tab-open[^>]*aria-current="true"/);
    expect(body).toContain(`aria-label="${messages.closeRun} test"`);
    expect(body).toContain(`aria-label="demo test, ${label}"`);
    expect(body).toContain(`aria-hidden="true">${badge}</small>`);
  });
});
