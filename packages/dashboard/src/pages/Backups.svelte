<script lang="ts">
  import { RxFerrixError } from "@rxferrix/client";
  import { useAction, useMutation, useQuery } from "@rxferrix/svelte";
  import { onMount } from "svelte";
  import {
    scheduler,
    settings,
    type SettingsView,
    type BackupInfo,
    type PendingRestore,
    type ReplicationStatus,
    type RestartInfo,
  } from "../lib/api.js";
  import {
    cancelRestore,
    createBackup,
    deleteBackup,
    downloadBackup,
    getReplication,
    listBackups,
    restartServer,
    saveBlob,
    stagePointInTime,
    stageRestore,
    type PointInTimeRequest,
    uploadRestore,
    waitForOrgRestore,
    waitForRestart,
  } from "../lib/admin.js";
  import { dashboardContext } from "../lib/context.js";
  import { formatBytes, formatRelative, formatTime, errorText } from "../lib/format.js";
  import { href, link, ORG } from "../lib/router.svelte.js";
  import PageHeading from "../components/PageHeading.svelte";
  import BackupSettings from "../components/BackupSettings.svelte";
  import Replication from "../components/Replication.svelte";
  import TableTransfer from "../components/TableTransfer.svelte";
  import Empty from "../components/Empty.svelte";

  /** Backups and restores (`/api/admin/backups*`, `/api/admin/restore*`), with replication and table export/import. */
  const ctx = dashboardContext();
  const crons = useQuery(scheduler.crons, () => ({}));
  const runCronNow = useMutation(scheduler.runCronNow);
  const schedule = $derived(crons.data?.find((c) => c.name === "rxferrix-backup") ?? null);
  const scheduleArgs = $derived.by(() => {
    const a = schedule?.args as { schedule?: { to?: string | null; keep?: number; includeAux?: boolean; includeFiles?: boolean } } | null;
    return a?.schedule ?? null;
  });

  // The `backups` setting (schedule and destination), edited in the BackupSettings dialog.
  const getSettings = useAction(settings.get);
  let settingsView = $state<SettingsView | null>(null);
  let configuring = $state(false);
  async function loadSettings() {
    try {
      settingsView = await getSettings({});
    } catch {
      // Shown as unavailable; the rest of the page works without it.
    }
  }
  // The backups of an org go with the main database's.
  onMount(() => void (ORG || loadSettings()));

  let target = $state<string | null>(null);
  let backups = $state<BackupInfo[] | null>(null);
  let listError = $state<string | null>(null);
  let includeAux = $state(false);
  let includeFiles = $state(true);
  let creating = $state(false);
  let busyName = $state<string | null>(null);
  /** Snapshot ts of the backups created from this page (the listing doesn't know them). */
  let knownTs = $state<Record<string, number>>({});
  let now = $state(Date.now());
  // Staged restores (docs/CONTRACT.md §4.4): validated now, applied when the server starts next.
  let pending = $state<PendingRestore | null>(null);
  let restartInfo = $state<RestartInfo>({ available: false, exitCode: null });
  let restoreError = $state<string | null>(null);
  let staging = $state<string | null>(null);
  let restarting = $state<"waiting" | "timeout" | null>(null);
  // Continuous replication (`--replicate-to`; docs/CONTRACT.md §4.4): null when off.
  let replication = $state<ReplicationStatus | null>(null);
  let replicationKnown = $state(false);

  async function refresh() {
    try {
      const r = await listBackups(ctx.auth);
      target = r.target;
      backups = r.backups;
      pending = r.pendingRestore;
      restartInfo = r.restart;
      replication = r.replication;
      replicationKnown = true;
      listError = null;
    } catch (e) {
      listError = errorText(e);
    }
  }
  async function refreshReplication() {
    try {
      replication = await getReplication(ctx.auth);
      replicationKnown = true;
    } catch {
      // The next full refresh reports errors.
    }
  }
  onMount(() => {
    void refresh();
    // Scheduled backups appear without a reload; the replication lag is polled more often.
    const t = setInterval(() => {
      now = Date.now();
      void refresh();
    }, 15_000);
    const r = setInterval(() => {
      if (!replication) return;
      now = Date.now();
      void refreshReplication();
    }, 3_000);
    return () => {
      clearInterval(t);
      clearInterval(r);
    };
  });
  // A scheduled run that finished: list again.
  $effect(() => {
    if (schedule?.lastJobState === "success") void refresh();
  });

  async function create() {
    creating = true;
    try {
      const b = await createBackup(ctx.auth, { includeAux, includeFiles });
      if (b.ts !== null) knownTs = { ...knownTs, [b.name]: b.ts };
      ctx.toast(`Backup ${b.name} stored (${formatBytes(b.bytes)})`);
      await refresh();
    } catch (e) {
      ctx.toast(`Backup failed: ${errorText(e)}`, "error");
    } finally {
      creating = false;
    }
  }

  async function download(b: BackupInfo) {
    busyName = b.name;
    try {
      saveBlob(await downloadBackup(ctx.auth, b.name));
    } catch (e) {
      ctx.toast(`Download failed: ${errorText(e)}`, "error");
    } finally {
      busyName = null;
    }
  }

  async function remove(b: BackupInfo) {
    if (!confirm(`Delete the backup ${b.name}? This can't be undone.`)) return;
    busyName = b.name;
    try {
      await deleteBackup(ctx.auth, b.name);
      ctx.toast(`Deleted ${b.name}`);
      await refresh();
    } catch (e) {
      ctx.toast(errorText(e), "error");
    } finally {
      busyName = null;
    }
  }

  async function runScheduledNow() {
    try {
      await runCronNow({ name: "rxferrix-backup" });
      ctx.toast("Scheduled backup started");
    } catch (e) {
      ctx.toast(e instanceof RxFerrixError ? e.message : String(e), "error");
    }
  }

  const restoreWarning = ORG
    ? `It replaces ALL data of ${ORG} once its database is closed and opened again; the current database files are ` +
      "kept in pre-restore-<time>/ in its directory. The backup is checked completely first."
    : "It replaces ALL data (users, sessions, administrators and settings included) the next time the server starts; " +
    "the current database files are kept in pre-restore-<time>/ in the data directory. The backup is checked " +
    "completely first.";

  async function restore(label: string, stage: () => Promise<{ pendingRestore: PendingRestore | null; restart: RestartInfo }>) {
    restoreError = null;
    staging = label;
    try {
      const r = await stage();
      pending = r.pendingRestore;
      restartInfo = r.restart;
      ctx.toast(`${label} checked and staged; it is restored at the next ${ORG ? "opening" : "start"}`);
    } catch (e) {
      restoreError = errorText(e);
    } finally {
      staging = null;
    }
  }

  function restoreBackup(b: BackupInfo) {
    if (!confirm(`Restore ${b.name}?\n\n${restoreWarning}`)) return;
    void restore(b.name, () => stageRestore(ctx.auth, b.name));
  }

  function restoreUpload(e: Event & { currentTarget: HTMLInputElement }) {
    const input = e.currentTarget;
    const file = input.files?.[0];
    input.value = "";
    if (!file) return;
    if (!confirm(`Restore ${file.name} (${formatBytes(file.size)}) from this computer?\n\n${restoreWarning}`)) return;
    void restore(file.name, () => uploadRestore(ctx.auth, file, file.name));
  }

  function restorePoint(label: string, point: PointInTimeRequest) {
    if (!confirm(`Restore the data as it was at ${label}?\n\n${restoreWarning}`)) return;
    void restore(`The state at ${label}`, () => stagePointInTime(ctx.auth, point));
  }

  async function cancelPending() {
    if (!pending || !confirm(`Cancel the restore of ${pending.source}? The current data stays.`)) return;
    try {
      await cancelRestore(ctx.auth);
      ctx.toast("Restore canceled");
    } catch (e) {
      ctx.toast(errorText(e), "error");
    }
    await refresh();
  }

  async function restartNow() {
    if (!pending) return;
    const ok = confirm(
      ORG
        ? `Restore ${pending.source} now?\n\nEveryone who uses ${ORG} is disconnected for a moment.`
        : restartInfo.servers
          ? `Restore ${pending.source} now?\n\nEveryone is disconnected until most of the servers have a copy of it, and ` +
            "sessions that aren't in the backup end (you may have to sign in again)."
          : `Restart the server now to restore ${pending.source}?\n\nOpen requests finish, then the server exits with code ` +
            `${restartInfo.exitCode} for its supervisor to start it again. Everyone is disconnected for a few seconds, and ` +
            "sessions that aren't in the backup end (you may have to sign in again).",
    );
    if (!ok) return;
    try {
      await restartServer(ctx.auth);
    } catch (e) {
      ctx.toast(errorText(e), "error");
      return;
    }
    restarting = "waiting";
    if (await (ORG ? waitForOrgRestore(ctx.auth) : waitForRestart())) location.reload();
    else restarting = "timeout";
  }

</script>

<div class="page">
  <header class="page-header">
    <PageHeading title="Backups and data" description="Create recovery points, restore data, and move tables between environments." icon="backups" />
    <button onclick={refresh}>Refresh</button>
  </header>
  <div class="page-body">
    <section class="card section" aria-labelledby="b-head">
      <div class="head row">
        <h2 id="b-head">Backups</h2>
        <span class="spacer"></span>
        <button class="primary" onclick={create} disabled={creating}>{creating ? "Backing up…" : "Create backup"}</button>
      </div>
      <div class="backup-options row">
        <label class="inline"><input type="checkbox" bind:checked={includeAux} /> include the execution log and job history (aux.db)</label>
        <label class="inline"><input type="checkbox" bind:checked={includeFiles} /> include stored files</label>
      </div>
      <dl class="facts">
        <dt>Stored in</dt>
        <dd>
          <span class="mono" data-testid="backup-target">{target ?? "…"}</span>
          {#if settingsView}
            <button class="small configure" onclick={() => (configuring = true)} data-testid="configure-backups">Configure…</button>
          {/if}
        </dd>
        <dt>Schedule</dt>
        <dd data-testid="backup-schedule">
          {#if schedule}
            every <strong>{schedule.schedule.replace(/^every\s+/, "")}</strong>{scheduleArgs?.keep ? `, keeping the last ${scheduleArgs.keep}` : ""}{scheduleArgs?.includeAux ? ", with aux.db" : ""}{scheduleArgs?.includeFiles ? ", with files" : ""}
            · next {schedule.nextRun ? formatRelative(schedule.nextRun, now) : "—"}
            {#if schedule.lastJobState}· last run <span class="badge">{schedule.lastJobState}</span>{/if}
            · <button class="small" onclick={runScheduledNow}>Run now</button>
            · <a href={href("scheduler")} onclick={link}>cron <code>rxferrix-backup</code></a>
          {:else if ORG}
            <span class="muted">With the main database's: an org that changed is backed up right after it.</span>
          {:else}
            <span class="muted">No scheduled backups. Turn them on with <strong>Configure…</strong> (or start the server with <code>--backup-every 6h</code>).</span>
          {/if}
        </dd>
      </dl>
      <details class="help">
        <summary>How backups and restores work</summary>
        <p>
          A backup is a consistent snapshot taken while the server runs (writes are not blocked). It never contains
          <code>auth_secret.key</code>: settings secrets restore only with the same key file. <strong>Restore</strong>
          checks a backup completely and stages it; it replaces the database when the server starts next (or use
          the app's <code>restore &lt;archive&gt;</code> command while the server is stopped).
        </p>
      </details>
      {#if pending}
        <div class="pending" class:failed={pending.error} role="status" data-testid="pending-restore">
          <div class="pending-text">
            {#if pending.error}
              <strong>The staged restore of <span class="mono source">{pending.source}</span> could not be applied.</strong>
              <div class="error-text" data-testid="pending-restore-error">{pending.error}</div>
              <div>The server started on its current data. Cancel it, then restore again.</div>
            {:else}
              <p>
              <strong>Restore pending:</strong> <span class="mono source">{pending.source}</span>
              {#if pending.pointInTime}
                {@const p = pending.pointInTime}
                (committed {formatTime(p.time)}: the snapshot at ts {p.snapshotTs} plus {p.replayed} replayed commit{p.replayed === 1
                  ? ""
                  : "s"}{p.reached ? "" : "; the point asked for is beyond the newest replicated commit"}, {formatBytes(pending.bytes)})
              {:else}
                (snapshot ts {pending.ts}, taken
                {formatTime(pending.backupCreatedAt)}{pending.includesAux ? ", with the execution log" : ""}{pending.blobs
                  ? `, ${pending.blobs} file${pending.blobs === 1 ? "" : "s"}`
                  : ""}, {formatBytes(pending.bytes)})
              {/if}
              passed every check. It replaces the current data
              <strong>the next time {ORG ? "this org's database is opened" : "the server starts"}</strong>; the current files are kept in
              <code>pre-restore-…/</code>.
              </p>
              {#if pending.secretIgnored}<div class="faint">The archive's <code>auth_secret.key</code> is not restored (only the app's <code>restore</code> command restores it).</div>{/if}
              {#if restarting === "waiting"}
                <div data-testid="restarting">{ORG || restartInfo.servers ? "Restoring… this page reloads when it is done." : "Restarting… this page reloads when the server is back."}</div>
              {:else if restarting === "timeout"}
                <div class="error-text">The server hasn't come back yet. Check its supervisor (systemd, Docker).</div>
              {:else if !restartInfo.available}
                <div class="faint" data-testid="restart-hint">
                  Restart the server to apply it. (Started with <code>--restart-exit-code 75</code> under systemd or Docker, it
                  can restart itself from here.)
                </div>
              {/if}
            {/if}
          </div>
          <div class="pending-actions">
            {#if !pending.error && restartInfo.available && !restarting}
              <button class="primary" onclick={restartNow} data-testid="restart-now">{ORG || restartInfo.servers ? "Restore now" : "Restart now"}</button>
            {/if}
            <button class="danger" onclick={cancelPending} disabled={restarting === "waiting"} data-testid="cancel-restore">Cancel restore</button>
          </div>
        </div>
      {/if}
      {#if staging}
        <div class="faint" role="status" data-testid="restore-checking">Checking {staging}… (extracting, integrity check, schema, indexes)</div>
      {/if}
      {#if restoreError}
        <div class="alert" role="alert" data-testid="restore-error">Not restored: {restoreError}</div>
      {/if}
      <div class="row upload">
        <label class="inline faint small" for="restore-file">Restore an archive from this computer:</label>
        <input id="restore-file" type="file" accept=".zst,.tar.zst,application/zstd" onchange={restoreUpload} disabled={!!pending || !!staging} />
      </div>
      {#if listError}
        <div class="alert" role="alert">{listError}</div>
      {:else if backups === null}
        <p class="faint">Loading…</p>
      {:else if backups.length === 0}
        <Empty compact title="No backups yet" hint="Create one now, or schedule them with Configure… above." />
      {:else}
        <table class="grid" data-testid="backups">
          <thead><tr><th>Archive</th><th>Size</th><th>Created</th><th>Kind</th><th>Commit ts</th><th></th></tr></thead>
          <tbody>
            {#each backups as b (b.name)}
              <tr>
                <td class="mono">{b.name}</td>
                <td>{formatBytes(b.bytes)}</td>
                <td title={formatTime(b.createdAt)}>{formatRelative(b.createdAt, now)}</td>
                <td>{#if b.scheduled}<span class="badge" title="Rotated by --backup-keep">scheduled</span>{:else}<span class="badge">manual</span>{/if}</td>
                <td class="mono faint">{b.ts ?? knownTs[b.name] ?? "—"}</td>
                <td class="actions">
                  <button class="small" onclick={() => download(b)} disabled={busyName === b.name}>Download</button>
                  <button
                    class="small"
                    onclick={() => restoreBackup(b)}
                    disabled={busyName === b.name || !!pending || !!staging}
                    title={pending ? "A restore is pending" : "Check this backup and restore it at the next start"}>Restore</button>
                  <button class="small danger" onclick={() => remove(b)} disabled={busyName === b.name}>Delete</button>
                </td>
              </tr>
            {/each}
          </tbody>
        </table>
      {/if}
    </section>

    <Replication {replication} known={replicationKnown} {now} busy={!!pending || !!staging} restorePending={!!pending} onchange={refreshReplication} onrestore={restorePoint} />
    <TableTransfer />
  </div>
</div>

{#if configuring && settingsView}
  <BackupSettings
    view={settingsView}
    onclose={() => (configuring = false)}
    onsaved={(v) => {
      settingsView = v;
      void refresh();
    }}
  />
{/if}

<style>
  /* `:global`: shared with the sections in components of their own (Replication, TableTransfer). */
  .backup-options {
    margin-top: 16px;
    gap: 10px 20px;
  }
  .backup-options label {
    max-width: 100%;
    align-items: flex-start;
  }
  .backup-options input {
    flex-shrink: 0;
    margin-top: 2px;
  }
  .page-body :global(.small) {
    font-size: 12.5px;
  }
  .page-body {
    display: flex;
    flex-direction: column;
    gap: 16px;
  }
  .page-body :global(.section) {
    padding: 22px;
    min-width: 0;
    flex-shrink: 0;
  }
  .page-body :global(.head h2) {
    margin: 0;
  }
  .page-body :global(.facts) {
    display: grid;
    grid-template-columns: max-content minmax(0, 1fr);
    gap: 4px 14px;
    margin: 12px 0 6px;
    font-size: 13px;
    align-items: center;
  }
  .page-body :global(.facts dt) {
    color: var(--muted);
  }
  .page-body :global(.facts dd) {
    min-width: 0;
    margin: 0;
    overflow-wrap: anywhere;
  }
  .page-body :global(table.grid tbody tr) {
    cursor: default;
  }
  .page-body :global(.alert) {
    margin-top: 10px;
  }
  .pending {
    display: flex;
    flex-wrap: wrap;
    gap: 12px 20px;
    align-items: flex-start;
    justify-content: space-between;
    margin: 12px 0;
    padding: 12px 14px;
    border-radius: var(--radius);
    background: var(--warn-soft);
    border: 1px solid color-mix(in srgb, var(--warn) 30%, var(--border));
    font-size: 13px;
    line-height: 1.55;
  }
  .pending.failed {
    background: var(--err-soft);
    border-color: color-mix(in srgb, var(--err) 30%, var(--border));
  }
  .pending-text {
    display: flex;
    flex-direction: column;
    gap: 6px;
    flex: 1 1 420px;
    min-width: 0;
  }
  .pending-text p {
    margin: 0;
  }
  .pending .source {
    overflow-wrap: anywhere;
  }
  .pending-actions {
    display: flex;
    gap: 8px;
    flex-shrink: 0;
  }
  .upload {
    margin: 8px 0;
    gap: 8px;
  }
  .configure {
    margin-left: 8px;
  }
  .upload > * {
    min-width: 0;
    max-width: 100%;
  }
  .page-body :global(.section input[type="file"]) {
    max-width: 100%;
  }
  @media (max-width: 760px) {
    .page-body :global(.section) {
      padding: 16px;
    }
    .page-body :global(.head) {
      align-items: flex-start;
    }

    .page-body :global(.facts) {
      grid-template-columns: minmax(0, 1fr);
      gap: 6px;
    }
    .page-body :global(.facts dd) {
      margin-bottom: 8px;
    }
  }
</style>
