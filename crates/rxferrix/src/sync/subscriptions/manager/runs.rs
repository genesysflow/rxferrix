//! Running queries: the job lanes, runners and snapshots, and recording finished runs.

use super::*;

/// A finished run, ready to be recorded: its result serialized and hashed, its read set as sorted intervals. Built in
/// the runner task (`Prepared::new`), so the manager's single task doesn't spend O(result size) per run.
pub(super) struct Prepared {
    ts: u64,
    result: Arc<CachedResult>,
    ranges: Vec<(IndexId, Interval)>,
    auth_deps: AuthDeps,
    reads_clock: bool,
    /// It hit the query timeout ([`Manager::retries`]).
    timed_out: bool,
}

impl Prepared {
    /// `base`: the query's newest result before this run, if any.
    pub(super) fn new(run: QueryRun, dev: bool, base: Option<&QueryValue>) -> Prepared {
        let timed_out = run.result.as_ref().is_err_and(|e| e.chain().any(|c| c.is::<crate::error::QueryTimeout>()));
        let log_lines = crate::log::for_client(dev, run.log_lines);
        // Serialized here, once: the hash and every subscriber's frame use this text.
        let outcome = run.result.map(QueryValue::new).map_err(|e| ClientError::from_anyhow(&e, dev));
        // Subscribers almost all have `base` (clients accept diffs): computed here, the diff is ready when their
        // frames are written, instead of the first socket writer computing it while the others wait for it.
        if let (Ok(value), Some(base)) = (&outcome, base)
            && value.json() != base.json()
        {
            value.diff_from(base);
        }
        // Log lines don't count towards the hash: a rerun with the same result sends nothing.
        let hash = match &outcome {
            Ok(value) => hash_bytes(b"ok", value.json().as_bytes()),
            Err(e) => {
                let error = serde_json::to_vec(&serde_json::json!([e.message, e.data])).unwrap_or_default();
                hash_bytes(b"err", &error)
            }
        };
        let ranges: BTreeSet<(IndexId, Interval)> =
            run.read_set.ranges().map(|(index_id, range)| (index_id, Interval::from_range(range))).collect();
        Prepared {
            ts: run.ts,
            result: Arc::new(CachedResult { hash, outcome, log_lines }),
            ranges: ranges.into_iter().collect(),
            auth_deps: run.auth_deps,
            reads_clock: run.read_set.reads_clock(),
            timed_out,
        }
    }
}

/// What [`Manager::apply_run`] found.
pub(super) struct Applied {
    /// The result differs from the one before.
    changed: bool,
    /// The commit (behind the frontier) that already invalidated it, if one did.
    invalidated_by: Option<Cause>,
}

impl Manager {
    /// Queue `ids` (those not in flight already) to run at the newest generation. Returns how many were queued.
    pub(super) fn launch(&mut self, ids: impl IntoIterator<Item = SharedId>) -> u64 {
        let mut queue = self.queue.lock().unwrap_or_else(|e| e.into_inner());
        let mut n = 0;
        for id in ids {
            let Some(q) = self.queries.get_mut(&id) else { continue };
            if q.in_flight.is_some() {
                continue;
            }
            q.in_flight = Some(self.ts);
            let seq = self.next_job;
            self.next_job += 1;
            q.job = Some(seq);
            self.in_flight.insert(seq, self.ts);
            let lane = if q.cost_us >= SLOW_RUN_US { SLOW } else { FAST };
            let diffs = q.subscribers.iter().any(|(c, _)| self.conns.get(c).is_some_and(|c| c.mailbox.accepts_diffs()));
            queue.lanes[lane].push_back((id, seq, q.job(diffs)));
            n += 1;
        }
        drop(queue);
        // Counted when queued: results can reach clients right after, and the counter must never lag behind them.
        self.metrics.add_reruns(n);
        n
    }

    pub(super) fn queued(&self, lane: usize) -> usize {
        self.queue.lock().unwrap_or_else(|e| e.into_inner()).lanes[lane].len()
    }

    pub(super) fn event(&mut self, event: Event) {
        match event {
            Event::Ran { id, seq, run, started, elapsed } => {
                self.in_flight.remove(&seq);
                match self.queries.get_mut(&id) {
                    Some(q) => {
                        let us = elapsed.as_micros() as u64;
                        q.cost_us = if q.cost_us == 0 { us } else { (q.cost_us * 3 + us) / 4 };
                        self.finish_run(id, run, started, started + elapsed);
                    }
                    // Dropped while it ran: its job was marked cancelled, and is done now.
                    None => {
                        self.queue.lock().unwrap_or_else(|e| e.into_inner()).cancelled.remove(&seq);
                    }
                }
            }
            Event::Lost { id, seq } => {
                tracing::error!("a query execution task stopped early");
                self.in_flight.remove(&seq);
                match self.queries.get_mut(&id) {
                    Some(q) => {
                        (q.in_flight, q.job) = (None, None);
                        self.launch([id]);
                    }
                    None => {
                        self.queue.lock().unwrap_or_else(|e| e.into_inner()).cancelled.remove(&seq);
                    }
                }
            }
            Event::RunnerDone { generation, lane } => {
                if generation == self.generation {
                    self.runners[lane] -= 1;
                }
            }
            Event::SlowPermit(permit) => {
                self.requesting_permit = false;
                self.spare_permit = permit;
            }
            Event::Snapshot(result) => {
                self.requesting = false;
                match result {
                    Ok(snapshot) => self.spare = Some(snapshot),
                    Err(e) => {
                        tracing::error!("subscription manager: opening a snapshot failed: {e:#}");
                        self.retry = true;
                    }
                }
            }
        }
    }

    /// Start a generation if one is due and allowed, and make sure queued jobs have runners.
    pub(super) async fn pump(&mut self, app: &App) {
        self.update_hold();
        if self.in_flight.is_empty() {
            // Idle: don't pin a WAL snapshot.
            self.gen_snapshot = None;
        }
        let mut advanced = false;
        'pump: loop {
            // A new generation waits until the current one's fast lane is empty (or has no runner): queries invalidated
            // together then run at one ts, and commits landing meanwhile are coalesced. It waits neither for running
            // queries nor for queries known to be slow, which have a lane (and runners) of their own.
            if self.need_round && !advanced && !self.holding && (self.queued(FAST) == 0 || self.runners[FAST] == 0) {
                if self.queries.is_empty() && self.covering.is_empty() {
                    // Nothing to bring up to date: with no queries, any committed ts is consistent, so the frontier
                    // moves to the latest commit without a generation. (The query cache needs it current: a result
                    // is only adopted, and only served, at or behind the frontier.)
                    self.need_round = false;
                    let latest = *self.commits.borrow_and_update();
                    if latest > self.ts {
                        self.ts = latest;
                        self.cache.frontier.store(latest, Ordering::Release);
                    }
                } else {
                    match self.take_snapshot(app) {
                        Some(snapshot) if snapshot.ts > self.ts => {
                            self.advance(snapshot).await;
                            advanced = true;
                            continue 'pump;
                        }
                        Some(snapshot) => {
                            // Nothing committed since the frontier, as of the snapshot. A commit that landed since was
                            // just marked seen, so no notice of it will wake the loop: retry soon instead.
                            self.need_round = *self.commits.borrow_and_update() > self.ts;
                            self.retry |= self.need_round;
                            if self.gen_snapshot.is_none() && self.queued(FAST) + self.queued(SLOW) > 0 {
                                self.gen_snapshot = Some(snapshot);
                            }
                        }
                        None => {}
                    }
                }
            }
            for lane in [FAST, SLOW] {
                let queued = self.queued(lane);
                if queued == 0 {
                    continue;
                }
                let wanted = match lane {
                    FAST => self.max_runners.min(queued.div_ceil(PER_SNAPSHOT_MIN)),
                    _ => self.max_slow.min(queued),
                };
                while self.runners[lane] < wanted.max(1) {
                    // A slow-lane runner holds a slow permit while it runs.
                    let permit = match lane {
                        SLOW => match self.take_slow_permit(app) {
                            Some(p) => Some(p),
                            None => break,
                        },
                        _ => None,
                    };
                    // The fast lane's first runner uses the generation's snapshot; other runners an idle reader's.
                    let shared = if lane == FAST && self.runners[FAST] == 0 { self.gen_snapshot.clone() } else { None };
                    // Without a generation's snapshot nothing runs, and the slow lane has none to share (below): it
                    // moves on too, rather than leave its queries waiting while a commit lands (or for a whole hold).
                    let may_advance = !advanced
                        && match lane {
                            FAST => self.runners[FAST] * 2 <= wanted,
                            _ => self.gen_snapshot.is_none(),
                        };
                    // Opening a snapshot that can only be newer than the frontier is wasted unless it starts the next
                    // generation.
                    let stale_frontier = self.write_log.latest() > self.ts && !may_advance;
                    let snapshot = match shared {
                        Some(s) => s,
                        None => match if stale_frontier { None } else { self.take_snapshot(app) } {
                            Some(s) if s.ts == self.ts => s,
                            Some(s) if may_advance => {
                                // Newer, and the fast lane runs at under half the runners it wants (no reader was
                                // free when the generation started, and a commit landed since: none ever will be at
                                // this ts). Move on to the newer ts: the queue runs there, on as many readers as are
                                // free, rather than on a few for the whole generation.
                                self.advance(s).await;
                                advanced = true;
                                continue 'pump;
                            }
                            other => {
                                if other.is_some() || stale_frontier {
                                    self.need_round = true; // newer: commits landed, for the next generation
                                }
                                // A slow lane without a runner shares the generation's snapshot rather than wait.
                                match &self.gen_snapshot {
                                    Some(s) if lane == SLOW && self.runners[SLOW] == 0 => s.clone(),
                                    _ => break,
                                }
                            }
                        },
                    };
                    if self.gen_snapshot.is_none() {
                        self.gen_snapshot = Some(snapshot.clone());
                    }
                    self.spawn_runner(app, snapshot, lane, permit);
                }
            }
            break;
        }
        self.spare = None;
        self.spare_permit = None;
    }

    /// A spare slow permit, else a free one. If none is free, `None`, and one is requested (it arrives as an event).
    pub(super) fn take_slow_permit(&mut self, app: &App) -> Option<OwnedSemaphorePermit> {
        if let Some(p) = self.spare_permit.take().or_else(|| app.read_lanes().try_slow_permit()) {
            return Some(p);
        }
        if !self.requesting_permit {
            self.requesting_permit = true;
            let (app, tx) = (app.downgrade(), self.events_tx.clone());
            tokio::spawn(async move {
                let Some(app) = app.upgrade() else { return };
                let permit = app.read_lanes().slow_permit().await;
                let _ = tx.send(Event::SlowPermit(permit));
            });
        }
        None
    }

    /// A spare snapshot if it is not behind the frontier, else an idle reader's. If every reader is busy, `None`, and
    /// one is requested (it arrives as an event).
    pub(super) fn take_snapshot(&mut self, app: &App) -> Option<Arc<Snapshot>> {
        if let Some(s) = self.spare.take()
            && s.ts >= self.ts
        {
            return Some(s);
        }
        match app.db().try_snapshot() {
            Some(Ok(s)) => Some(s),
            Some(Err(e)) => {
                tracing::error!("subscription manager: opening a snapshot failed: {e:#}");
                self.retry = true;
                None
            }
            None => {
                if !self.requesting {
                    self.requesting = true;
                    let (app, tx) = (app.downgrade(), self.events_tx.clone());
                    tokio::spawn(async move {
                        let Some(app) = app.upgrade() else { return };
                        let _ = tx.send(Event::Snapshot(app.db().snapshot().await));
                    });
                }
                None
            }
        }
    }

    pub(super) fn spawn_runner(
        &mut self,
        app: &App,
        snapshot: Arc<Snapshot>,
        lane: usize,
        permit: Option<OwnedSemaphorePermit>,
    ) {
        debug_assert_eq!(snapshot.ts, self.ts);
        self.runners[lane] += 1;
        let (generation, queue, tx, app, dev) =
            (self.generation, self.queue.clone(), self.events_tx.clone(), app.downgrade(), self.dev);
        tokio::spawn(async move {
            let mut guard = RunnerGuard { tx: tx.clone(), generation, lane, job: None };
            loop {
                let next = {
                    let mut queue = queue.lock().unwrap_or_else(|e| e.into_inner());
                    loop {
                        if queue.generation != generation {
                            break None;
                        }
                        match queue.lanes[lane].pop_front() {
                            Some((_, seq, _)) if queue.cancelled.remove(&seq) => continue,
                            next => break next,
                        }
                    }
                };
                let Some((id, seq, (path, args, identity, base))) = next else { break };
                guard.job = Some((id, seq));
                let Some(app) = app.upgrade() else { break };
                let started = std::time::Instant::now();
                let run = app.query_in_snapshot(&snapshot, &path, args, &identity, crate::guard::Origin::Client).await;
                let elapsed = started.elapsed();
                drop(app);
                // Serialized, hashed and its read set sorted here, not on the manager's one task.
                let run = Prepared::new(run, dev, base.as_ref());
                guard.job = None;
                if tx.send(Event::Ran { id, seq, run, started, elapsed }).is_err() {
                    break;
                }
                // Queries rarely suspend; yield so this task neither hogs a thread the manager (or another runner)
                // needs nor keeps results from being applied as they come.
                tokio::task::yield_now().await;
            }
            // Release the reader (and the slow permit) before reporting the end.
            drop(snapshot);
            drop(permit);
            drop(guard);
        });
    }

    /// A run of `id` (from `started` to `ended`) finished: record its result as the newest version, re-key it, and try
    /// to send their update to the connections it serves (at the frontier, or at the run's ts). A result that is stale
    /// already is queued again.
    pub(super) fn finish_run(&mut self, id: SharedId, run: Prepared, started: Instant, ended: Instant) {
        let Some(q) = self.queries.get(&id) else { return }; // dropped meanwhile
        if q.in_flight.is_none() {
            debug_assert!(false, "a result for a query that is not in flight");
            return;
        }
        let s = run.ts;
        // As of now (`settle_key` may move some to other queries), in order: those of one connection are neighbours.
        let subscribers: Vec<(ConnId, QueryId)> = q.subscribers.iter().copied().collect();
        if run.timed_out {
            let attempt = self.retries.get(&id).map_or(0, |&(_, n)| n + 1);
            let wait = (RETRY_FIRST * 2u32.saturating_pow(attempt.min(16))).min(RETRY_MAX);
            self.retries.insert(id, (Instant::now() + wait, attempt));
        } else {
            self.retries.remove(&id);
        }
        let failed = run.result.outcome.is_err();
        self.first_run_over(id);
        let Applied { changed, invalidated_by } = self.apply_run(id, run);
        let stale = self.queries.get(&id).is_some_and(|q| !q.is_current());
        self.record_rerun(id, changed, failed, stale, started, ended);
        // A commit that landed while it ran (before its read set was known to the generation that saw the commit):
        // the rerun it causes, queued below, is that commit's, unless an earlier commit's is still going on.
        if let (Some(cause), Some(q)) = (invalidated_by, self.queries.get_mut(&id))
            && q.cause.is_none()
        {
            q.cause = Some(cause);
        }
        let mut split = Vec::new();
        self.settle_key(id, &mut split);
        self.sync_published(id);
        let answered = self.share_first_run(id);
        self.launch(split);
        let at_frontier = s == self.ts;
        let candidates = if at_frontier { &[self.ts][..] } else { &[self.ts, s] };
        for subs in subscribers.chunk_by(|a, b| a.0 == b.0) {
            let c = subs[0].0;
            // Most checks of a connection with many queries invalidated together would fail: the query that failed the
            // last one hasn't finished. With 1,000 connections on the same 50 queries (`bench_ws_fanout`), making them
            // took the manager's task most of a core at 50 commits/s.
            if at_frontier
                && !stale
                && self
                    .conns
                    .get(&c)
                    .is_some_and(|conn| conn.blocked_on.is_some_and(|(blocker, ts)| blocker != id && ts == self.ts))
            {
                continue;
            }
            if self.try_flush(c, candidates) || !stale {
                continue;
            }
            // Not every query of `c` is valid at one ts, and this one is stale already: count, to notice misalignment.
            let Some(conn) = self.conns.get_mut(&c) else { continue };
            let updates = conn.updates;
            for (_, qid) in subs {
                let Some(sub) = conn.subs.get_mut(qid) else { continue };
                if sub.runs.0 != updates {
                    sub.runs = (updates, 0);
                }
                sub.runs.1 += 1;
                if sub.runs.1 >= 2 && !conn.starving {
                    conn.starving = true;
                    self.starving.insert(c);
                }
            }
        }
        for c in answered {
            self.try_flush(c, &[self.ts]);
        }
        if let Some(q) = self.queries.get(&id)
            && !q.is_current()
            && q.in_flight.is_none()
        {
            self.metrics.record_stale_run();
            self.launch([id]);
        }
    }

    /// When the next timed-out query is due to run again ([`Manager::retries`]).
    pub(super) fn next_retry(&self) -> Instant {
        self.retries.values().map(|&(at, _)| at).min().unwrap_or_else(|| Instant::now() + RETRY_MAX)
    }

    /// Run again the timed-out queries that are due and still watched; forget those nobody watches.
    pub(super) fn retry_timed_out(&mut self) {
        let now = Instant::now();
        let due: Vec<SharedId> = self.retries.iter().filter(|(_, (at, _))| *at <= now).map(|(id, _)| *id).collect();
        let mut launch = Vec::new();
        for id in due {
            match self.queries.get(&id) {
                Some(q) if !q.subscribers.is_empty() => {
                    if q.in_flight.is_none() {
                        launch.push(id);
                    }
                    // Not due again until its run reports back (`finish_run` reschedules it, or forgets it).
                    if let Some(entry) = self.retries.get_mut(&id) {
                        entry.0 = now + RETRY_MAX * 60;
                    }
                }
                _ => {
                    self.retries.remove(&id);
                }
            }
        }
        self.launch(launch);
    }

    /// A run of `id` that a commit caused ([`SharedQuery::cause`]) finished: once one leaves it up to date, record the
    /// rerun. `changed` and `failed` are of this run; it changed if any of its runs did.
    fn record_rerun(
        &mut self,
        id: SharedId,
        changed: bool,
        failed: bool,
        stale: bool,
        started: Instant,
        ended: Instant,
    ) {
        let Some(q) = self.queries.get_mut(&id) else { return };
        let Some(cause) = &mut q.cause else { return };
        cause.runs += 1;
        cause.changed |= changed;
        if stale {
            // Commits invalidated it again while it ran: it is queued again, and recorded when up to date.
            return;
        }
        let cause = q.cause.take().expect("checked");
        let us = |at: Instant| at.saturating_duration_since(cause.committed).as_micros() as u64;
        let (args, args_hash) = reruns::Record::keep_args(&q.key.args);
        self.reruns.record(reruns::Record {
            commit_ts: cause.commit_ts,
            path: q.key.path.clone(),
            args,
            args_hash,
            index_id: cause.index_id,
            subscribers: q.subscribers.len() as u32,
            changed: cause.changed,
            failed,
            runs: cause.runs,
            queued_us: us(cause.queued),
            started_us: us(started),
            finished_us: us(ended),
            committed: cause.committed,
        });
    }

    /// Record a run of `id` as its newest version. Its validity ends at the first commit after the run's ts (up to the
    /// frontier) that wrote a key in its read set.
    pub(super) fn apply_run(&mut self, id: SharedId, run: Prepared) -> Applied {
        let frontier = self.ts;
        let Some(q) = self.queries.get_mut(&id) else { return Applied { changed: false, invalidated_by: None } };
        let Prepared { ts: _, result, ranges, auth_deps, reads_clock, timed_out: _ } = run;
        let hash = result.hash;
        let mut invalidated_by = None;
        let through = if run.ts >= frontier {
            OPEN
        } else {
            match self.write_log.timed_entries_between(run.ts, frontier) {
                // Trimmed: all we know is that it is valid at its own ts.
                None => run.ts,
                Some(entries) => entries
                    .iter()
                    .find_map(|(committed, e)| {
                        let (index_id, _) = e.writes.iter().find(|(index_id, key)| touches(&ranges, *index_id, key))?;
                        invalidated_by = Some(Cause {
                            commit_ts: e.ts,
                            index_id: *index_id,
                            committed: *committed,
                            queued: Instant::now(),
                            runs: 0,
                            changed: false,
                        });
                        Some(e.ts - 1)
                    })
                    .unwrap_or(OPEN),
            }
        };
        // A retry of a run that failed (timed out) at the same ts, with nothing committed since: it replaces it.
        let replaced = q
            .versions
            .back()
            .is_some_and(|v| v.ts == run.ts && v.result.outcome.is_err())
            .then(|| q.versions.pop_back())
            .flatten();
        // A retry at a later ts (commits the timed-out run didn't depend on came in between): the error held until
        // just before this run. Left open, it would be the version found at every ts after this run's validity ends.
        // A commit it did depend on (a timed-out run keeps what it read until then) may have closed it meanwhile,
        // while the retry was in flight, at a ts past this run's: the versions must not overlap either.
        if let Some(prev) = q.versions.back_mut()
            && prev.ts < run.ts
            && prev.through >= run.ts
        {
            prev.through = run.ts - 1;
        }
        debug_assert!(q.versions.back().is_none_or(|v| v.ts < run.ts), "versions in ts order");
        debug_assert!(q.versions.back().is_none_or(|v| v.through < run.ts), "versions don't overlap");
        // Against what it replaces, if anything: subscribers may have been sent the error. The version before the
        // error (kept while older jobs are in flight) may well have this very result.
        let changed = match &replaced {
            Some(error) => error.result.hash != hash,
            None => q.versions.back().is_none_or(|v| v.result.hash != hash),
        };
        q.versions.push_back(Version { ts: run.ts, through, result });
        q.deps = auth_deps;
        q.reads_clock = reads_clock;
        (q.in_flight, q.job) = (None, None);
        if ranges != q.ranges {
            for (index_id, interval) in &q.ranges {
                self.index.remove(*index_id, interval, id);
            }
            for (index_id, interval) in &ranges {
                self.index.insert(*index_id, interval.clone(), id);
            }
            q.ranges = ranges;
        }
        if changed {
            for &(c, qid) in &q.subscribers {
                if let Some(conn) = self.conns.get_mut(&c) {
                    conn.touched.insert(qid);
                }
            }
        }
        self.trim_versions(id);
        Applied { changed, invalidated_by }
    }

    /// Drop the versions of `id` no update can use any more: those that end before the oldest job in flight was
    /// queued. If many are left (a long run is in flight), keep only those a connection watching `id` may still need.
    pub(super) fn trim_versions(&mut self, id: SharedId) {
        let floor = self.in_flight.values().next().copied().unwrap_or(self.ts);
        let Some(q) = self.queries.get(&id) else { return };
        let floor = if q.versions.len() > VERSIONS_KEPT {
            q.subscribers
                .iter()
                .filter_map(|(c, _)| self.conns.get(c))
                .flat_map(|conn| conn.subs.values())
                .filter_map(|sub| self.queries.get(&sub.shared)?.in_flight)
                .min()
                .unwrap_or(self.ts)
                .max(floor)
        } else {
            floor
        };
        let q = self.queries.get_mut(&id).expect("checked");
        while q.versions.len() > 1 && q.versions[0].through < floor {
            q.versions.pop_front();
        }
    }
}

#[cfg(test)]
mod tests {
    use serde_json::json;

    use super::*;
    use crate::sync::interval::End;
    use crate::testing::TestApp;
    use crate::writelog::CommitEntry;

    fn ok(n: i64) -> Arc<CachedResult> {
        result(json!(n))
    }

    fn result(value: Value) -> Arc<CachedResult> {
        let value = QueryValue::new(value);
        Arc::new(CachedResult {
            hash: hash_bytes(b"ok", value.json().as_bytes()),
            outcome: Ok(value),
            log_lines: vec![],
        })
    }

    fn run(ts: u64, result: Arc<CachedResult>) -> Prepared {
        Prepared { ts, result, ranges: vec![], auth_deps: AuthDeps::None, reads_clock: false, timed_out: false }
    }

    /// A query's run at ts 10 timed out, and its subscriber was sent the error. The retry, at the same ts (nothing
    /// committed since), takes the error's place and brings back the result from before it. That one is still kept
    /// while an older job is in flight: "changed" must be against the error it replaces, not against it, or the
    /// subscriber is never told and stays on the error until the next commit the query depends on.
    #[tokio::test]
    async fn a_retry_that_restores_the_result_before_a_timeout_reaches_those_sent_the_timeout() {
        let t = crate::testing::TestApp::new().await.unwrap();
        let (_commands, rx) = mpsc::channel(1);
        let (cache, reruns) = (Arc::new(QueryCache::new(false)), Arc::new(Reruns::default()));
        let mut m = Manager::new(t.app(), Arc::new(Metrics::default()), rx, cache, reruns);
        m.ts = 10;
        let (mailbox, _doorbell) = Mailbox::new();
        let (c, qid, id) = (1, 7, 0);
        let error = ClientError { kind: crate::error::ErrorKind::Server, message: "timed out".into(), data: None };
        let error =
            Arc::new(CachedResult { hash: hash_bytes(b"err", b"timed out"), outcome: Err(error), log_lines: vec![] });
        let key = QueryKey { path: "q:f".into(), args: "{}".into(), scope: Scope::Any };
        m.queries.insert(
            id,
            SharedQuery {
                key: key.clone(),
                args: json!({}),
                identity: Identity::default(),
                subscribers: [(c, qid)].into(),
                // Valid through 9 (a commit at 10 wrote into its read set), then the timeout at 10.
                versions: [
                    Version { ts: 5, through: 9, result: ok(1) },
                    Version { ts: 10, through: OPEN, result: error.clone() },
                ]
                .into(),
                deps: AuthDeps::None,
                ranges: vec![],
                in_flight: Some(10),
                job: Some(2),
                cost_us: 0,
                idle: None,
                reads_clock: false,
                cause: None,
            },
        );
        m.by_key.insert(key, id);
        let mut conn = Conn::new(mailbox.clone());
        conn.subs.insert(qid, Sub { shared: id, sent: Some((10, error.hash)), runs: (0, 0) });
        conn.sent = (0, 0, 10);
        m.conns.insert(c, conn);
        m.subscriptions = 1;
        // Another query's job, queued before the commit at 10, still runs; the retry's job was queued at 10.
        m.in_flight.extend([(1, 9), (2, 10)]);

        m.apply_run(id, run(10, ok(1)));
        m.in_flight.remove(&2);
        assert_eq!(m.queries[&id].versions.len(), 2, "the version before the timeout is kept (the case at hand)");
        m.flush(c, 10);
        let (update, _, _) = mailbox.take_one();
        let changed = update.map(|u| u.changed).unwrap_or_default();
        assert!(
            matches!(changed.get(&qid), Some(StateModification::QueryUpdated { .. })),
            "the subscriber sent the timeout gets the result again: {changed:?}"
        );
    }

    /// The only query to run is a slow one, and a commit has landed that the manager hasn't been told of yet: no
    /// generation's snapshot is there to share, and one of its own would be newer than the frontier. It runs there,
    /// and doesn't wait for something else to happen (its connection may be holding new generations).
    #[tokio::test]
    async fn a_slow_query_queued_as_a_commit_lands_gets_a_runner() {
        for holding in [false, true] {
            let t = crate::testing::TestApp::new().await.unwrap();
            let (_commands, rx) = mpsc::channel(1);
            let (cache, reruns) = (Arc::new(QueryCache::new(false)), Arc::new(Reruns::default()));
            let mut m = Manager::new(t.app(), Arc::new(Metrics::default()), rx, cache, reruns);
            let key = QueryKey { path: "q:slow".into(), args: "{}".into(), scope: Scope::Any };
            let id = m.create(key, json!({}), Identity::default());
            m.queries.get_mut(&id).unwrap().cost_us = SLOW_RUN_US;
            let (mailbox, _doorbell) = Mailbox::new();
            let mut conn = Conn::new(mailbox);
            (conn.waiting, conn.starving) = (true, holding);
            conn.subs.insert(5, Sub { shared: id, sent: None, runs: (0, 0) });
            m.queries.get_mut(&id).unwrap().subscribers.insert((1, 5));
            m.conns.insert(1, conn);
            m.starving.extend(holding.then_some(1));
            m.subscriptions = 1;
            m.launch([id]);
            t.create_user("ann@example.com", None).await.unwrap();
            let ts = t.app().db().write_log().latest();
            assert!(ts > m.ts);
            m.pump(t.app()).await;
            assert_eq!((m.holding, m.runners[SLOW], m.ts), (holding, 1, ts));
            #[cfg(debug_assertions)]
            m.check_invariants();
        }
    }

    /// Queries invalidated together finish one by one, in any order: a connection watching all of them gets one
    /// update, when the last finishes, and one watching some of them when those have. In between, the manager knows
    /// which query a connection waits for, and doesn't check it when another finishes.
    #[tokio::test]
    async fn a_connection_is_updated_once_when_the_last_of_its_queries_finishes() {
        let t = crate::testing::TestApp::new().await.unwrap();
        for order in [[0, 1, 2], [0, 2, 1], [1, 0, 2], [1, 2, 0], [2, 0, 1], [2, 1, 0]] {
            let (_commands, rx) = mpsc::channel(1);
            let (cache, reruns) = (Arc::new(QueryCache::new(false)), Arc::new(Reruns::default()));
            let mut m = Manager::new(t.app(), Arc::new(Metrics::default()), rx, cache, reruns);
            m.ts = 10;
            // Connection 1 watches queries 0, 1 and 2 (query 1 twice), connection 2 only query 1.
            let watched: [(ConnId, &[(QueryId, SharedId)]); 2] =
                [(1, &[(5, 0), (6, 1), (7, 2), (8, 1)]), (2, &[(5, 1)])];
            for id in 0..3 {
                let key = QueryKey { path: format!("q:{id}").into(), args: "{}".into(), scope: Scope::Any };
                m.create(key, json!({}), Identity::default());
                let q = m.queries.get_mut(&id).unwrap();
                // Valid through 9: a commit at 10 wrote into its read set.
                q.versions.push_back(Version { ts: 5, through: 9, result: ok(1) });
                (q.in_flight, q.job) = (Some(10), Some(id));
                m.in_flight.insert(id, 10);
            }
            let mut mailboxes = Vec::new();
            for (c, subs) in watched {
                let (mailbox, _doorbell) = Mailbox::new();
                let mut conn = Conn::new(mailbox.clone());
                conn.sent = (0, 0, 5);
                for &(qid, id) in subs {
                    conn.subs.insert(qid, Sub { shared: id, sent: Some((5, ok(1).hash)), runs: (0, 0) });
                    m.queries.get_mut(&id).unwrap().subscribers.insert((c, qid));
                    m.subscriptions += 1;
                }
                m.conns.insert(c, conn);
                mailboxes.push(mailbox);
            }

            let mut finished = Vec::new();
            for id in order {
                m.in_flight.remove(&id);
                m.finish_run(id, run(10, ok(2)), Instant::now(), Instant::now());
                finished.push(id);
                for ((c, subs), mailbox) in watched.iter().zip(&mailboxes) {
                    let done = subs.iter().all(|(_, id)| finished.contains(id));
                    let last = done && subs.iter().any(|&(_, watched)| watched == id);
                    let update = mailbox.take_one().0;
                    assert_eq!(update.is_some(), last, "order {order:?}, after {finished:?}, connection {c}");
                    if let Some(update) = update {
                        assert_eq!((update.ts, update.changed.len()), (10, subs.len()));
                    }
                    let blocked_on = m.conns[c].blocked_on;
                    if done {
                        assert_eq!(blocked_on, None);
                    } else if let Some((blocker, _)) = blocked_on {
                        assert!(!finished.contains(&blocker), "still blocked on {blocker}, which finished");
                    }
                }
                #[cfg(debug_assertions)]
                m.check_invariants();
            }
        }
    }

    // ---- first runs, shared between sessions ----

    /// The query that every caller below watches.
    const QID: QueryId = 7;

    /// Ann on two devices, Bob, and two anonymous clients.
    fn callers() -> Vec<Identity> {
        let user = || Identity::user(crate::Id::from_doc_id(crate::id::DocId::new_random(1)), None);
        let on = |user: &Identity, session: &str| Identity { session_id: Some(session.into()), ..user.clone() };
        let (ann, bob) = (user(), user());
        vec![on(&ann, "a1"), on(&ann, "a2"), on(&bob, "b"), Identity::anonymous(), Identity::anonymous()]
    }

    /// A manager that `callers` (connections 0, 1, ..) have just subscribed with, all to the same query: one first run
    /// is queued per session. Runs finish when the test says so ([`finish`]).
    fn subscribed(t: &TestApp, callers: &[Identity]) -> (Manager, Vec<Arc<Mailbox>>) {
        let (_commands, rx) = mpsc::channel(1);
        let (cache, reruns) = (Arc::new(QueryCache::new(true)), Arc::new(Reruns::default()));
        let mut m = Manager::new(t.app(), Arc::new(Metrics::default()), rx, cache, reruns);
        // Commits only as the test makes them. No runner is ever started, as after a failed snapshot.
        m.write_log = Arc::new(WriteLog::new(m.ts));
        m.retry = true;
        let mut mailboxes = Vec::new();
        for (conn, identity) in (0..).zip(callers) {
            let (mailbox, _doorbell) = Mailbox::new();
            m.handle(Command::Connect { conn, mailbox: mailbox.clone() });
            m.handle(Command::Authenticate { conn, version: 1, identity: identity.clone() });
            mailbox.take();
            let add = QuerySetModification::Add { query_id: QID, udf_path: "q:f".into(), args: json!({}) };
            m.handle(Command::Modify { conn, query_set: 1, modifications: vec![add], bytes: 0 });
            mailboxes.push(mailbox);
        }
        check(&m);
        (m, mailboxes)
    }

    fn check(m: &Manager) {
        #[cfg(debug_assertions)]
        m.check_invariants();
        assert_eq!(m.in_flight.len(), due(m).len(), "a job of a dropped query counts as in flight");
    }

    /// The query that connection `c` watches now.
    fn watched(m: &Manager, c: ConnId) -> SharedId {
        m.conns[&c].subs[&QID].shared
    }

    /// The queries that are queued or running, oldest first.
    fn due(m: &Manager) -> Vec<SharedId> {
        let mut ids: Vec<SharedId> =
            m.queries.iter().filter(|(_, q)| q.in_flight.is_some()).map(|(id, _)| *id).collect();
        ids.sort_unstable();
        ids
    }

    fn finish(m: &mut Manager, id: SharedId, run: Prepared) {
        let seq = m.queries[&id].job.expect("in flight");
        m.event(Event::Ran { id, seq, run, started: Instant::now(), elapsed: Duration::ZERO });
        check(m);
    }

    /// The results a connection was sent since the last call, each with the identity version it came at.
    fn received(mailbox: &Mailbox) -> Vec<(u64, Value)> {
        let mut results = Vec::new();
        for update in mailbox.take().0 {
            for change in update.changed.values() {
                let result = match change {
                    StateModification::QueryUpdated { value, .. } => value.value().clone(),
                    _ => json!("failed"),
                };
                results.push((update.identity, result));
            }
        }
        results
    }

    /// Whichever session's first run finishes first, everyone gets one result, the one that a run of their own would
    /// have given; and the query ran once for all those it is the same for.
    #[tokio::test]
    async fn a_first_run_answers_those_it_is_valid_for_and_no_one_else() {
        let t = TestApp::new().await.unwrap();
        let callers = callers();
        // What a query reads of the caller, and for how many of them it differs.
        type Reads = fn(&Identity) -> AuthDeps;
        let queries: [(&str, Reads, usize); 5] = [
            ("nothing", |_| AuthDeps::None, 1),
            ("whether they are signed in", |_| AuthDeps::Role, 2),
            ("the same, and then the id", |i| if i.is_anonymous() { AuthDeps::Role } else { AuthDeps::Principal }, 3),
            ("the id", |_| AuthDeps::Principal, 3),
            ("the session", |_| AuthDeps::Session, 4),
        ];
        for (reads, deps, runs) in queries {
            let result_for = |identity: &Identity| json!(format!("{:?}", Scope::of(deps(identity), identity)));
            for first in 0..callers.len() as ConnId {
                let (mut m, mailboxes) = subscribed(&t, &callers);
                assert_eq!(due(&m).len(), 4, "one per session, and one for the anonymous");
                let (mut next, mut ran) = (Some(watched(&m, first)), 0);
                while let Some(id) = next {
                    let identity = m.queries[&id].identity.clone();
                    let run = run(m.ts, result(result_for(&identity)));
                    finish(&mut m, id, Prepared { auth_deps: deps(&identity), ..run });
                    ran += 1;
                    next = due(&m).last().copied();
                }
                assert_eq!(ran, runs, "runs of a query that reads {reads}; {first} first");
                assert_eq!((m.queries.len(), m.first_runs.len()), (runs, 0));
                for (c, (mailbox, identity)) in mailboxes.iter().zip(&callers).enumerate() {
                    let got = received(mailbox);
                    assert_eq!(got, [(1, result_for(identity))], "{c} of a query that reads {reads}; {first} first");
                }
            }
        }
    }

    /// A first run's error may be its alone, and a result that a commit has made out of date is no answer to a query
    /// subscribed at the frontier: the others run themselves.
    #[tokio::test]
    async fn a_first_run_that_failed_or_is_out_of_date_answers_no_one_else() {
        let t = TestApp::new().await.unwrap();
        for what in ["failed", "timed out", "out of date"] {
            let (mut m, mailboxes) = subscribed(&t, &callers());
            let first = watched(&m, 0);
            let stale = what == "out of date";
            let run_of_first = if stale {
                let ts = m.ts;
                m.write_log.append(CommitEntry { ts: ts + 1, writes: vec![(3, vec![5])] });
                m.ts = ts + 1;
                Prepared { ranges: vec![(3, Interval { start: vec![], end: End::Unbounded })], ..run(ts, ok(1)) }
            } else {
                let kind = crate::error::ErrorKind::Server;
                let outcome = Err(ClientError { kind, message: what.into(), data: None });
                let failure = Arc::new(CachedResult { hash: hash_bytes(b"err", b"x"), outcome, log_lines: vec![] });
                Prepared { timed_out: what == "timed out", ..run(m.ts, failure) }
            };
            finish(&mut m, first, run_of_first);
            assert_eq!(received(&mailboxes[0]), [(1, if stale { json!(1) } else { json!("failed") })], "{what}");
            assert!(mailboxes[1..].iter().all(|mailbox| mailbox.is_empty()), "{what}");
            // One each for Ann's other session, Bob and the anonymous; and the first again, if it is out of date.
            assert_eq!(due(&m).len(), 3 + usize::from(stale), "{what}");
            if stale {
                let again = run(m.ts, ok(2));
                finish(&mut m, first, again);
                assert!(due(&m).is_empty(), "up to date now, it answers everyone");
                assert!(mailboxes.iter().all(|mailbox| received(mailbox) == [(1, json!(2))]));
            }
        }
    }

    /// The only connection behind a first run closes while it runs: nothing comes of it, and nobody waited for it.
    #[tokio::test]
    async fn a_connection_that_closes_during_its_first_run_holds_up_no_one() {
        let t = TestApp::new().await.unwrap();
        let (mut m, mailboxes) = subscribed(&t, &callers());
        let first = watched(&m, 0);
        let seq = m.queries[&first].job.unwrap();
        m.queue.lock().unwrap().lanes[FAST].retain(|(_, queued, _)| *queued != seq); // a runner took it
        m.handle(Command::Disconnect { conn: 0 });
        check(&m);
        assert_eq!(due(&m).len(), 3);
        let late = run(m.ts, ok(1));
        m.event(Event::Ran { id: first, seq, run: late, started: Instant::now(), elapsed: Duration::ZERO });
        check(&m);
        assert!(m.queue.lock().unwrap().cancelled.is_empty());
        assert!(mailboxes.iter().all(|mailbox| mailbox.is_empty()));

        let (next, now) = (watched(&m, 2), run(m.ts, ok(1)));
        finish(&mut m, next, now);
        assert!(due(&m).is_empty());
        assert!(mailboxes[1..].iter().all(|mailbox| received(mailbox) == [(1, json!(1))]));
    }

    /// A socket changes its user while its query's first run is due: it is answered as the user it subscribed as, then
    /// as the new one, and never gets one's result as the other.
    #[tokio::test]
    async fn switching_users_while_a_first_run_is_due_keeps_their_results_apart() {
        let t = TestApp::new().await.unwrap();
        let everyone = callers();
        let (ann, bob) = (everyone[0].clone(), everyone[2].clone());
        for (to, deps) in [
            (Identity { session_id: bob.session_id.clone(), ..ann.clone() }, AuthDeps::Principal),
            (Identity::anonymous(), AuthDeps::Principal),
            (Identity::anonymous(), AuthDeps::Role),
            (Identity::anonymous(), AuthDeps::None),
        ] {
            let result_for = |identity: &Identity| json!(format!("{:?}", Scope::of(deps, identity)));
            let (mut m, mailboxes) = subscribed(&t, &[ann.clone(), bob.clone()]);
            m.handle(Command::Authenticate { conn: 1, version: 2, identity: to.clone() });
            while let Some(&id) = due(&m).first() {
                let run = run(m.ts, result(result_for(&m.queries[&id].identity)));
                finish(&mut m, id, Prepared { auth_deps: deps, ..run });
            }
            assert_eq!(received(&mailboxes[0]), [(1, result_for(&ann))]);
            assert_eq!(m.conns[&1].sent.1, 2, "answered as the new user too");
            // Told again only if it differs.
            let mut expected = vec![(1, result_for(&bob)), (2, result_for(&to))];
            expected.dedup_by(|b, a| a.1 == b.1);
            assert_eq!(received(&mailboxes[1]), expected, "{deps:?}");
        }
    }
}
