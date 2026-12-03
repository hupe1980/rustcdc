<script lang="ts">
  // Which source tables flow where, as the lineage backend is told. Every name here comes from the
  // database or the configuration, so it is rendered as text and only as text.
  import Symbol from "../components/Symbol.svelte";
  import Sheet from "../components/Sheet.svelte";
  import CurlLine from "../components/CurlLine.svelte";
  import { ApiError, get, type Lineage, type LineageFlow } from "../lib/api";
  import { bySource, columnsExplanation, columnsLabel, deliveryTone } from "../lib/lineage";
  import { ago, count } from "../lib/format";
  import { copy } from "../lib/clipboard";
  import { curl } from "../lib/curl";

  const POLL_MS = 5000;
  const SNIPPET = '[lineage]\njob = "orders-cdc"\nurl = "https://marquez.example.com"';

  let lineage = $state<Lineage | null>(null);
  let error = $state("");
  let selected = $state<LineageFlow | null>(null);
  let copied = $state<"event" | "snippet" | null>(null);

  async function load() {
    try {
      lineage = await get<Lineage>("/lineage");
      error = "";
    } catch (e) {
      error = (e as ApiError).message;
    }
  }
  $effect(() => {
    void load();
    const timer = setInterval(load, POLL_MS);
    return () => clearInterval(timer);
  });

  async function take(what: "event" | "snippet", text: string) {
    if (await copy(text)) {
      copied = what;
      setTimeout(() => (copied = null), 1600);
    }
  }

  const since = (at: string) => ago((Date.now() - Date.parse(at)) / 1000);
</script>

<div class="lineage">
  {#if error}
    <p class="error" role="alert"><Symbol name="warning" size={14} />{error}</p>
  {:else if !lineage}
    <span class="skeleton" style="width: 40%"></span>
  {:else if !lineage.enabled}
    <section class="card empty">
      <div class="glyph" aria-hidden="true"><Symbol name="lineage" size={28} /></div>
      <h2>Lineage is off</h2>
      <p class="muted">A job name and a backend URL report every table this pipeline reads and every place it writes to, with the columns that arrive untouched, to Marquez, DataHub, OpenMetadata or any OpenLineage backend.</p>
      <div class="snippet">
        <pre class="mono">{SNIPPET}</pre>
        <button class="btn plain" onclick={() => take("snippet", SNIPPET)} aria-label="Copy the configuration">
          <Symbol name={copied === "snippet" ? "check" : "copy"} size={14} />{copied === "snippet" ? "Copied" : "Copy"}
        </button>
      </div>
      <p class="muted fine">Without <code>url</code>, events go where <code>openlineage.yml</code> or <code>OPENLINEAGE_URL</code> says, else to standard error.</p>
    </section>
  {:else}
    {@const tone = deliveryTone(lineage)}
    <section class="card head">
      <div class="job">
        <span class="label">Job</span>
        <span class="mono strong">{lineage.job.namespace}/{lineage.job.name}</span>
        <span class="muted mono run" title="Run id">{lineage.run_id}</span>
        <span class="muted to">Sending to <span class="mono">{lineage.destination}</span> · configured by {lineage.configured_by}</span>
      </div>
      <div class="delivery">
        <span class="state {tone}">
          <Symbol name={tone === "healthy" ? "check" : "warning"} size={11} />
          {count(lineage.delivery.sent)} sent{#if lineage.delivery.failed} · {count(lineage.delivery.failed)} failed{/if}{#if lineage.delivery.dropped} · {count(lineage.delivery.dropped)} dropped{/if}
        </span>
        <button class="btn" disabled={!lineage.event} onclick={() => lineage?.enabled && take("event", JSON.stringify(lineage.event, null, 2))}>
          <Symbol name={copied === "event" ? "check" : "copy"} size={13} />{copied === "event" ? "Copied" : "Copy event"}
        </button>
      </div>
    </section>

    {#if lineage.flows_refused}
      <p class="note attention" role="status">
        <Symbol name="warning" size={14} />{count(lineage.flows_refused)} flows beyond the tracker's limit were not reported.
      </p>
    {/if}

    {#if lineage.flows.length === 0}
      <p class="muted hint">Nothing delivered yet. A flow appears once a batch carrying it is committed.</p>
    {:else}
      <section class="card">
        <table>
          <caption class="sr-only">Flows from source tables to destinations</caption>
          <thead>
            <tr><th scope="col">Source</th><th scope="col"><span class="sr-only">to</span></th><th scope="col">Destination</th><th scope="col">Columns</th><th scope="col">Last seen</th></tr>
          </thead>
          <tbody>
            {#each bySource(lineage.flows) as [key, flows] (key)}
              {#each flows as flow, i (`${key}→${flow.destination?.namespace}/${flow.destination?.name}`)}
                <tr class:more={i > 0}>
                  <td>
                    {#if i === 0}
                      <span class="mono strong">{flow.source.name}</span>
                      <span class="muted mono ns">{flow.source.namespace}</span>
                    {/if}
                  </td>
                  <td class="arrow" aria-hidden="true"><Symbol name="destination" size={14} /></td>
                  <td>
                    {#if flow.destination}
                      <span class="mono strong">{flow.destination.name}</span>
                      <span class="muted mono ns">{flow.destination.namespace}</span>
                    {:else}
                      <span class="muted">No dataset (stdout)</span>
                    {/if}
                  </td>
                  <td>
                    <button class="btn plain claim" onclick={() => (selected = flow)}>
                      <span class="state {flow.column_lineage === 'identity' ? 'healthy' : 'neutral'}">
                        <Symbol name={flow.column_lineage === "identity" ? "check" : "info"} size={11} />{columnsLabel(flow)}
                      </span>
                    </button>
                  </td>
                  <td class="muted">{since(flow.last_seen_at)}</td>
                </tr>
              {/each}
            {/each}
          </tbody>
        </table>
      </section>
    {/if}
    <CurlLine command={curl("GET", "/lineage")} />
  {/if}
</div>

{#if selected}
  <Sheet title="{selected.source.name} → {selected.destination?.name ?? 'stdout'}" onclose={() => (selected = null)}>
    <p class="muted">{columnsExplanation(selected)}</p>
    {#if selected.column_lineage === "identity" && selected.columns}
      <table>
        <caption class="sr-only">Column mapping</caption>
        <thead><tr><th scope="col">Source column</th><th scope="col">Destination column</th></tr></thead>
        <tbody>
          {#each selected.columns as column (column)}
            <tr><td class="mono">{column}</td><td class="mono">{column}</td></tr>
          {/each}
        </tbody>
      </table>
    {/if}
    <p class="muted fine">First seen {since(selected.first_seen_at)}, last seen {since(selected.last_seen_at)}.</p>
    {#snippet actions()}
      <button class="btn primary" onclick={() => (selected = null)}>Done</button>
    {/snippet}
  </Sheet>
{/if}

<style>
  .lineage {
    height: 100%;
    overflow: auto;
    padding: var(--s5);
    display: grid;
    gap: var(--s4);
    align-content: start;
    max-width: 1080px;
  }
  .empty { display: grid; justify-items: start; gap: var(--s2); max-width: 64ch; }
  .empty h2 { margin: 0; font: 600 17px/1.3 var(--display); }
  .empty p { margin: 0; }
  .glyph { width: 48px; height: 48px; border-radius: 12px; display: grid; place-items: center; color: var(--accent-ink); background: var(--accent-soft); }
  .snippet { display: flex; align-items: flex-start; gap: var(--s2); width: 100%; background: var(--surface-2); border-radius: var(--r); padding: var(--s2) var(--s2) var(--s2) var(--s3); }
  .snippet pre { flex: 1; margin: 0; white-space: pre-wrap; }
  .fine { font-size: 12px; }
  .head { display: flex; align-items: center; justify-content: space-between; gap: var(--s3); flex-wrap: wrap; }
  .job { display: grid; gap: 2px; min-width: 0; }
  .label { font-size: 11px; color: var(--muted); text-transform: uppercase; letter-spacing: 0.04em; }
  .strong { font-weight: 600; overflow-wrap: anywhere; }
  .run { font-size: 11px; }
  .to { font-size: 12px; overflow-wrap: anywhere; }
  .delivery { display: flex; align-items: center; gap: var(--s2); }
  .note { display: flex; gap: 6px; align-items: center; margin: 0; padding: 8px 12px; border-radius: var(--r); }
  .note.attention { color: var(--attention); background: var(--attention-soft); }
  table { width: 100%; border-collapse: collapse; }
  th { text-align: left; font-size: 12px; color: var(--muted); font-weight: 500; padding: 6px 8px; }
  td { padding: 8px; border-top: 0.5px solid var(--separator); vertical-align: top; }
  /* A source's further destinations continue its row group rather than start a new one. */
  tr.more td:first-child { border-top-color: transparent; }
  td .ns { display: block; font-size: 11px; overflow-wrap: anywhere; }
  .arrow { color: var(--faint); width: 1%; }
  .claim { padding: 0; height: auto; }
  .state.neutral { color: var(--text-2); background: var(--fill); }
  .error { display: flex; gap: 6px; align-items: center; color: var(--stalled); }
  .hint { max-width: 60ch; }
</style>
