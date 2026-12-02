<script lang="ts">
  import FieldControl from "../FieldControl.svelte";
  import { humanizeIdentifier, localizedText } from "../format";
  import type { Messages } from "../messages";
  import type { RunStore } from "../run-store.svelte";
  let { store, messages, language }: { store: RunStore; messages: Messages; language: string } = $props();
  let heading = $state<HTMLElement>();
  $effect(() => { if (store.question) queueMicrotask(() => heading?.focus()); });

  function externalHref(raw: string, host: string): string | null {
    try {
      const url = new URL(raw);
      if (url.protocol === "https:" && url.href === raw && url.hostname === host
          && !url.username && !url.password) return url.href;
    } catch { /* No link for invalid or non-canonical URLs. */ }
    return null;
  }

  function submitAnswer(event: SubmitEvent): void {
    event.preventDefault();
    const form = event.currentTarget;
    if (!(form instanceof HTMLFormElement) || !form.checkValidity()) {
      if (form instanceof HTMLFormElement) form.reportValidity();
      return;
    }
    const data = new FormData(form);
    const choices = Object.fromEntries((store.question?.mcp_urls ?? []).map(({ id }) => [id, data.get(`mcp-url:${id}`)]));
    void store.withError(() => store.answerQuestion(choices));
  }
</script>

{#if store.question}
  <section id="question-panel" class="interaction-card" aria-labelledby="question-title">
    <div class="interaction-heading">
      <span class="interaction-index" aria-hidden="true">?</span>
      <h2 id="question-title" tabindex="-1" bind:this={heading}>
        {localizedText(store.question.title || humanizeIdentifier(store.question.id), store.question.title_i18n, language)}
      </h2>
    </div>
    {#key store.question.id}
    <form
      class="answer-form"
      aria-busy={store.pendingAction === "answering"}
      onsubmit={submitAnswer}
    >
      {#each store.question.mcp_urls ?? [] as request (request.id)}
        {@const href = externalHref(request.url, request.host)}
        <fieldset class="external-request" dir="ltr">
          <legend>{request.requester}</legend>
          <p><bdi>{request.message}</bdi></p>
          <p><strong>{request.host}</strong><br /><code>{request.url}</code></p>
          {#if href}
            <p><a href={href} target="_blank" rel="noopener noreferrer">{messages.mcpExternalOpen}</a></p>
            <label><input type="radio" name={`mcp-url:${request.id}`} value="accept" required /> {messages.mcpExternalAccept}</label>
          {:else}
            <p>{messages.mcpExternalUnsafe}</p>
          {/if}
          <label><input type="radio" name={`mcp-url:${request.id}`} value="decline" required /> {messages.mcpExternalDecline}</label>
          <label><input type="radio" name={`mcp-url:${request.id}`} value="cancel" required /> {messages.mcpExternalCancel}</label>
        </fieldset>
      {/each}
      <div class="field-grid">
        {#each store.question.fields as field}
          {@const answer = store.values[`question:${field.id}`]}
          <FieldControl
            {field}
            value={answer === undefined ? field.default : answer}
            valueKey={`question:${field.id}`}
            requiredLabel={messages.required}
            {language}
            onValue={(id, value) => store.setValue(id, value)}
            onFile={(id, file) => store.withError(() => store.setFileValue(id, file))}
          />
        {/each}
      </div>
      <button class="primary-btn" type="submit" disabled={store.pendingAction !== null}>
        {store.pendingAction === "answering" ? messages.answering
          : store.question.mcp_urls == null ? messages.answer
          : store.question.mcp_urls.length === 0 ? messages.mcpExternalRetry : messages.mcpExternalSubmit}
      </button>
    </form>
    {/key}
  </section>
{/if}

<style>
  /* Question card scoped to user interaction. */
  .interaction-card {
    background: var(--surface-subtle);
    border: 1px solid var(--line);
    border-radius: var(--radius-xl);
    margin-top: 28px;
    padding: 22px;
  }

  .interaction-heading {
    align-items: center;
    display: flex;
    gap: 11px;
    margin-bottom: 20px;
  }

  .interaction-heading h2 {
    font-size: 17px;
    margin: 0;
  }

  .interaction-index {
    align-items: center;
    background: var(--accent);
    border-radius: var(--space-sm);
    color: var(--accent-contrast);
    display: inline-flex;
    font-size: 13px;
    font-weight: 800;
    height: 28px;
    justify-content: center;
    width: 28px;
  }

  .external-request {
    min-width: 0;
    overflow-wrap: anywhere;
  }

  .external-request label {
    display: block;
  }

  .answer-form .primary-btn {
    justify-self: end;
  }

  @media (max-width: 600px) {
    .answer-form .primary-btn {
      justify-self: stretch;
      width: 100%;
    }
  }
</style>
