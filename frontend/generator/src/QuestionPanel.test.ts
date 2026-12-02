import { render } from "svelte/server";
import { expect, it } from "vitest";
import type { FormSpec } from "./api/client";
import QuestionPanel from "./components/QuestionPanel.svelte";
import { currentMessages } from "./messages";
import { RunStore } from "./run-store.svelte";

it("renders a stored null answer instead of the field default", () => {
  const store = new RunStore();
  store.question = {
    id: "question-1",
    title: "Question",
    fields: [{
      id: "nullable",
      type: "nullable",
      label: "Nullable answer",
      schema: { oneOf: [{ type: "null", title: "Nullable answer" }, { type: "string", title: "Text" }] },
      default: "fallback",
    }],
  } as unknown as FormSpec;
  store.values = { "question:nullable": null };

  const rendered = render(QuestionPanel, {
    props: { store, messages: currentMessages("en"), language: "en" },
  });

  expect(rendered.body).toContain('<output aria-label="Nullable answer">null</output>');
});

it("renders a restored batch as escaped text and user-clicked links only", () => {
  const store = new RunStore();
  store.question = {
    id: "mcp-url:round-one",
    title: "External steps",
    fields: [],
    mcp_urls: [
      { id: "response_0", requester: "server/tool", message: "<img src=bad>", host: "example.test", url: "https://example.test/path?one=1&two=2#step" },
      { id: "response_1", requester: "server/tool", message: "Unsafe", host: "example.test", url: "javascript:alert(1)" },
    ],
  };
  const { body } = render(QuestionPanel, { props: { store, messages: currentMessages("en"), language: "en" } });
  expect(body).toContain("server/tool");
  expect(body).toContain("&lt;img src=bad");
  expect(body).not.toContain("<img");
  expect(body).toContain("<strong>example.test</strong>");
  expect(body).toContain('href="https://example.test/path?one=1&amp;two=2#step" target="_blank" rel="noopener noreferrer"');
  expect(body).not.toContain('href="javascript:');
  expect(body).not.toMatch(/prefetch|<iframe|checked/);
  expect(body.match(/value="accept"/g)).toHaveLength(1);
  expect(body.match(/value="decline"/g)).toHaveLength(2);
  expect(body.match(/value="cancel"/g)).toHaveLength(2);
  expect(body).toContain("Dismiss for now");
  expect(body).not.toContain("Cancel the tool request");
  expect(body).toContain("Send choices and continue");

  store.question = { ...store.question, id: "mcp-url:retry", mcp_urls: [] };
  const retry = render(QuestionPanel, { props: { store, messages: currentMessages("en"), language: "en" } });
  expect(retry.body).toContain("Check again");
  expect(retry.body).not.toContain("<a ");
});
