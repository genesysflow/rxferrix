<script lang="ts">
  import type { ExportFormat, ImportMode, ImportReport } from "../lib/api.js";
  import { exportTable, importFormatOf, importTable, saveBlob } from "../lib/admin.js";
  import { dashboardContext } from "../lib/context.js";
  import { errorText, formatBytes, nameWithCount } from "../lib/format.js";
  import { href, link } from "../lib/router.svelte.js";

  /** Export of a table and JSONL/CSV import into one (`/api/admin/export|import/{table}`). */
  const ctx = dashboardContext();

  // Export
  const tables = $derived(ctx.tables ?? []);
  const appTables = $derived(tables.filter((t) => !t.system));
  const withCount = (table: string) => nameWithCount(table, ctx.documents(table));
  let exportName = $state("");
  let exportFormat = $state<ExportFormat>("jsonl");
  let exporting = $state(false);
  $effect(() => {
    if (!exportName && appTables[0]) exportName = appTables[0].name;
  });

  async function runExport() {
    if (!exportName) return;
    exporting = true;
    try {
      const d = await exportTable(ctx.auth, exportName, exportFormat);
      saveBlob(d);
      ctx.toast(`Exported ${exportName} (${formatBytes(d.blob.size)})`);
    } catch (e) {
      ctx.toast(`Export failed: ${errorText(e)}`, "error");
    } finally {
      exporting = false;
    }
  }

  // Import
  let importName = $state("");
  let importMode = $state<ImportMode>("insert");
  let importFile = $state<File | null>(null);
  let importFormat = $state<ExportFormat>("jsonl");
  let importing = $state(false);
  let importResult = $state<{ ok: true; report: ImportReport } | { ok: false; error: string } | null>(null);
  $effect(() => {
    if (!importName && appTables[0]) importName = appTables[0].name;
  });

  async function runImport() {
    if (!importName || !importFile) return;
    if (importMode === "replace" && !confirm(`Replace mode deletes every document of ${importName} (${ctx.documents(importName) ?? "?"}) before importing. Continue?`)) return;
    importing = true;
    importResult = null;
    try {
      const report = await importTable(ctx.auth, importName, importMode, importFile, importFormat);
      importResult = { ok: true, report };
      ctx.toast(`Imported into ${importName}`);
    } catch (e) {
      importResult = { ok: false, error: errorText(e) };
    } finally {
      importing = false;
    }
  }

  const modeHelp: Record<ImportMode, string> = {
    insert: "Add documents; fails if an id already exists.",
    upsert: "Add new documents and replace those whose id exists.",
    replace: "Delete every document of the table first, then add these.",
  };
</script>

<div class="two">
  <section class="card section" aria-labelledby="e-head">
    <h2 id="e-head">Export a table</h2>
    <p class="muted small">The whole table from one consistent snapshot, in id order. Secrets of system tables are masked.</p>
    <div class="row">
      <select aria-label="Table to export" bind:value={exportName}>
        <optgroup label="App tables">
          {#each appTables as t (t.name)}<option value={t.name}>{withCount(t.name)}</option>{/each}
        </optgroup>
        <optgroup label="System tables">
          {#each tables.filter((t) => t.system) as t (t.name)}<option value={t.name}>{withCount(t.name)}</option>{/each}
        </optgroup>
      </select>
      <select aria-label="Export format" bind:value={exportFormat}>
        <option value="jsonl">JSONL</option>
        <option value="csv">CSV</option>
      </select>
      <button onclick={runExport} disabled={exporting || !exportName}>{exporting ? "Exporting…" : "Export"}</button>
    </div>
  </section>

  <section class="card section" aria-labelledby="i-head">
    <h2 id="i-head">Import into a table</h2>
    <p class="muted small">JSONL or CSV, as exported. Every document is checked before anything is written.</p>
    <details class="help">
      <summary>File formats</summary>
      <p>
        JSONL has one document per line; CSV has a header row, and its cells are typed with the table's fields. Every
        document is validated against the table before anything is written; ids and creation times are kept.
      </p>
    </details>
    <div class="form">
      <label for="import-table">Table</label>
      <select id="import-table" bind:value={importName}>
        {#each appTables as t (t.name)}<option value={t.name}>{withCount(t.name)}</option>{/each}
      </select>
      <label for="import-mode">Mode</label>
      <div>
        <select id="import-mode" bind:value={importMode}>
          <option value="insert">insert</option>
          <option value="upsert">upsert</option>
          <option value="replace">replace</option>
        </select>
        <span class="faint small" class:error-text={importMode === "replace"}>{modeHelp[importMode]}</span>
      </div>
      <label for="import-file">File</label>
      <input
        id="import-file"
        type="file"
        accept=".jsonl,.ndjson,.csv,application/x-ndjson,application/json,text/csv,text/plain"
        onchange={(e) => {
          importFile = e.currentTarget.files?.[0] ?? null;
          if (importFile) importFormat = importFormatOf(importFile.name);
        }}
      />
      <label for="import-format">Format</label>
      <select id="import-format" bind:value={importFormat}>
        <option value="jsonl">JSONL</option>
        <option value="csv">CSV</option>
      </select>
    </div>
    <div class="row">
      <button class="primary" onclick={runImport} disabled={importing || !importFile || !importName}>
        {importing ? "Importing…" : "Import"}
      </button>
      {#if importFile}<span class="faint small">{importFile.name} · {formatBytes(importFile.size)}</span>{/if}
    </div>
    {#if importResult?.ok}
      {@const r = importResult.report}
      <div class="result" role="status" data-testid="import-result">
        {#each r.tables as t (t.table)}
          <div>
            <strong>{t.documents}</strong> document{t.documents === 1 ? "" : "s"} imported into <a href={href("data", [t.table])} onclick={link}>{t.table}</a>
            {#if t.replaced}· {t.replaced} replaced{/if}
            {#if t.deleted}· {t.deleted} deleted first{/if}
            {#if t.droppedFields.length}
              <div class="muted">Left out fields the table doesn't define: {t.droppedFields.join(", ")}</div>
            {/if}
          </div>
        {/each}
        {#if r.remappedIds}<div class="muted">Ids were rewritten for this database's table numbers.</div>{/if}
        {#if r.missingFiles}<div class="error-text">{r.missingFiles} referenced files are missing.</div>{/if}
      </div>
    {:else if importResult && !importResult.ok}
      <div class="alert" role="alert" data-testid="import-error">Nothing was imported.{"\n"}{importResult.error}</div>
    {/if}
  </section>
</div>

<style>
  .two {
    display: grid;
    grid-template-columns: repeat(auto-fit, minmax(min(100%, 380px), 1fr));
    gap: 16px;
  }
  .form {
    display: grid;
    grid-template-columns: max-content minmax(0, 1fr);
    gap: 8px 12px;
    align-items: center;
    margin: 6px 0 10px;
  }
  .form label {
    color: var(--muted);
    font-size: 13px;
  }
  .form select {
    margin-right: 8px;
  }
  .result {
    margin-top: 10px;
    padding: 8px 12px;
    border-radius: var(--radius);
    background: var(--ok-soft);
    color: var(--text);
  }
  .form > * {
    min-width: 0;
    max-width: 100%;
  }
  @media (max-width: 760px) {
    .form {
      grid-template-columns: minmax(0, 1fr);
      gap: 6px;
    }
  }
</style>
