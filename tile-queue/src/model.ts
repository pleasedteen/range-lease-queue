// Core domain model + durable store for the tile-validation queue.
//
// Everything is interval-based: a job is one inclusive tile range, segments
// (claimable portions of a job) are sub-ranges, and confirmed results are kept
// as merged inclusive ranges. A job covering a billion tile numbers therefore
// needs only a handful of records.
//
// Ownership model:
//   - Each segment is available | leased | closed.
//   - Claiming (or taking over an expired lease) bumps the segment epoch and
//     issues a fresh token. Submission eligibility is bound to the token, i.e.
//     to the tile's *current* assignment. Once an assignment ends (expiry,
//     split, return-to-front, release, close), requests carrying the old token
//     can no longer confirm anything -- even if the same worker later
//     re-claims the same tiles and holds freshly computed results.
//   - Batches are idempotent: the client supplies a batchId; the outcome of an
//     applied batch is recorded and replayed on retry, so a lost response never
//     double-counts and can always be looked up afterwards.
//
// Persistence: the whole state is interval-level and small, so every mutation
// synchronously rewrites one JSON file atomically (tmp + rename, with fsync of
// the file and its directory). Several service processes may serve the same
// queue from one shared DATA_DIR: a kernel flock(2) on a sibling lock file
// serializes their mutations (held for the lifetime of a helper child process,
// so the OS releases it automatically even if the service is SIGKILLed), and
// each process reloads the state file under the lock before touching its
// in-memory copy, so every entry always settles requests against the newest
// durable state. A restart simply reloads it: confirmed results, current
// assignments and unexpired leases all survive.

import { spawn, type ChildProcess } from 'node:child_process';
import {
  closeSync, constants as FS, existsSync, fsyncSync, mkdirSync,
  openSync, readFileSync, renameSync, writeSync,
} from 'node:fs';
import { join } from 'node:path';
import { createHash, randomUUID } from 'node:crypto';

export type Range = [number, number]; // inclusive [start, end]

export interface Job {
  id: string;
  start: number;
  end: number;
  createdAt: number;
  completedAt: number | null;
}

export type SegmentState = 'available' | 'leased' | 'closed';

export interface Segment {
  id: string;
  jobId: string;
  start: number;
  end: number;
  state: SegmentState;
  owner: string | null;
  epoch: number; // bumped on every (re)assignment; token below is only valid for the current epoch
  token: string | null;
  expiresAt: number | null;
}

export interface RejectedTile {
  tile: number;
  reason: 'INVALID_TILE' | 'NOT_COVERED' | 'MISMATCH';
}

export interface BatchOutcome {
  confirmed: number[];
  alreadyConfirmed: number[];
  rejected: RejectedTile[];
}

export interface BatchRecord {
  batchId: string;
  segmentId: string;
  epoch: number;
  workerId: string;
  bodyHash: string;
  outcome: BatchOutcome;
  at: number;
}

/**
 * Idempotency record for a claim request. If the response to a claim is lost
 * (e.g. the service entry died before the client received it), retrying the
 * *same* claimId through any service entry returns the original lease instead
 * of assigning something new -- as long as that assignment is still the
 * current one for the segment.
 */
export interface ClaimRecord {
  claimId: string;
  workerId: string;
  segmentId: string;
  epoch: number;
  token: string;
  at: number;
}

export interface State {
  jobs: Record<string, Job>;
  segments: Record<string, Segment>;
  confirmed: Record<string, Range[]>; // jobId -> merged inclusive ranges
  batches: Record<string, BatchRecord>; // batchId -> recorded outcome
  claims?: Record<string, ClaimRecord>; // claimId -> recorded assignment
}

// ---------------------------------------------------------------------------
// interval helpers (sorted, disjoint, merged, inclusive ranges)
// ---------------------------------------------------------------------------

export function insertRange(ranges: Range[], s: number, e: number): Range[] {
  const out: Range[] = [];
  let ns = s;
  let ne = e;
  let placed = false;
  for (const [a, b] of ranges) {
    if (b < ns - 1) {
      out.push([a, b]);
    } else if (a > ne + 1) {
      if (!placed) {
        out.push([ns, ne]);
        placed = true;
      }
      out.push([a, b]);
    } else {
      ns = Math.min(ns, a);
      ne = Math.max(ne, b);
    }
  }
  if (!placed) out.push([ns, ne]);
  return out;
}

export function isCovered(ranges: Range[], t: number): boolean {
  for (const [a, b] of ranges) {
    if (t < a) return false;
    if (t <= b) return true;
  }
  return false;
}

/** true iff every tile in [s, e] is covered */
export function fullyCovers(ranges: Range[], s: number, e: number): boolean {
  for (const [a, b] of ranges) {
    if (a <= s && b >= e) return true;
    if (a > s) return false;
  }
  return false;
}

/** first tile in [s, e] not covered, or null */
export function firstUncovered(ranges: Range[], s: number, e: number): number | null {
  let cur = s;
  for (const [a, b] of ranges) {
    if (b < cur) continue;
    if (a > e) break;
    if (a > cur) return cur;
    cur = Math.max(cur, b + 1);
    if (cur > e) return null;
  }
  return cur <= e ? cur : null;
}

/** the not-yet-covered sub-ranges of [s, e] */
export function subtractRanges(ranges: Range[], s: number, e: number): Range[] {
  const out: Range[] = [];
  let cur = s;
  for (const [a, b] of ranges) {
    if (b < cur) continue;
    if (a > e) break;
    if (a > cur) out.push([cur, Math.min(a - 1, e)]);
    cur = Math.max(cur, b + 1);
    if (cur > e) break;
  }
  if (cur <= e) out.push([cur, e]);
  return out;
}

export function countRanges(ranges: Range[]): number {
  let n = 0;
  for (const [a, b] of ranges) n += b - a + 1;
  return n;
}

// ---------------------------------------------------------------------------
// store
// ---------------------------------------------------------------------------

export interface StoreConfig {
  maxSegments: number; // global cap on independently claimable portions
  defaultLeaseMs: number;
  maxLeaseMs: number;
  maxBatchSize: number;
  expected: (tile: number) => string; // fixture verifier
}

export type ApiError = { ok: false; error: string; status: number; message: string };
export type Ok<T> = T & { ok: true };
export type Result<T> = Ok<T> | ApiError;

function err(status: number, error: string, message: string): ApiError {
  return { ok: false, status, error, message };
}

export class Store {
  state: State;
  readonly dir: string;
  readonly file: string;
  private readonly lockPath: string;
  /** lock is not reentrant: each request handler acquires it at most once */
  private locked = false;
  readonly cfg: StoreConfig;

  private constructor(dir: string, cfg: StoreConfig, state: State) {
    this.dir = dir;
    this.cfg = cfg;
    mkdirSync(dir, { recursive: true });
    this.file = join(dir, 'state.json');
    this.lockPath = join(dir, 'state.lock');
    this.state = state;
    this.state.claims ??= {};
  }

  /**
   * Construct under the exclusive lock so two services starting together
   * cannot both initialize an empty state.
   */
  static async create(dir: string, cfg: StoreConfig): Promise<Store> {
    mkdirSync(dir, { recursive: true });
    const file = join(dir, 'state.json');
    const lockPath = join(dir, 'state.lock');
    const probe = openSync(lockPath, FS.O_RDWR | FS.O_CREAT, 0o644);
    closeSync(probe);
    const store = new Store(dir, cfg, { jobs: {}, segments: {}, confirmed: {}, batches: {}, claims: {} });
    await store.acquireLockAsync();
    try {
      if (existsSync(file)) {
        store.state = JSON.parse(readFileSync(file, 'utf8')) as State;
        store.state.claims ??= {};
      } else {
        store.saveLocked();
      }
    } finally {
      store.releaseLock();
    }
    return store;
  }

  /**
   * Re-read the durable state. Another service entry sharing this DATA_DIR may
   * have advanced it since our last lock; under the lock the file is stable.
   */
  private reload(): void {
    this.state = JSON.parse(readFileSync(this.file, 'utf8')) as State;
    this.state.claims ??= {};
  }

  /**
   * Cross-process mutual exclusion via kernel flock(2). The helper is a bash
   * process that opens the lock file on fd 9, takes the flock with its
   * builtin, and then `exec sleep N`s in place: the sleep image keeps fd 9 (and
   * thus the lock) and there is no intermediate shell child holding a copy.
   * Killing the helper closes fd 9 and the kernel releases the lock instantly;
   * if this service is SIGKILLed first, the sleep TTL reaps the orphan. Grant
   * is detected via /proc (comm becomes "sleep"). Node 22 exposes no flock
   * API, hence the helper.
   */
  private static readonly LOCK_HOLD_SECONDS = 600;
  private static readonly LOCK_WAIT_MS = 30_000;

  private lockHolder: ChildProcess | null = null;

  private async acquireLockAsync(): Promise<void> {
    if (this.locked) throw new Error('store lock is not reentrant');
    const probe = openSync(this.lockPath, FS.O_RDWR | FS.O_CREAT, 0o644);
    closeSync(probe);
    const holder = spawn(
      'bash',
      ['-c', `exec 9>"${this.lockPath}"; flock 9; exec sleep ${Store.LOCK_HOLD_SECONDS}`],
      { stdio: 'ignore' },
    );
    this.lockHolder = holder;
    const parked = new Int32Array(new SharedArrayBuffer(4));
    const deadline = Date.now() + Store.LOCK_WAIT_MS;
    for (;;) {
      if (holder.exitCode !== null || holder.signalCode !== null) {
        this.lockHolder = null;
        throw new Error(`queue lock helper exited early (code=${holder.exitCode} signal=${holder.signalCode})`);
      }
      // bash -> sleep transition happens only AFTER the flock was granted.
      let comm = '';
      try {
        comm = readFileSync(`/proc/${holder.pid}/comm`, 'utf8').trim();
      } catch {
        // proc entry briefly unavailable; retry
      }
      if (comm === 'sleep') {
        this.locked = true;
        return;
      }
      if (Date.now() > deadline) {
        holder.kill('SIGKILL');
        this.lockHolder = null;
        throw new Error(`timed out after ${Store.LOCK_WAIT_MS}ms waiting for the queue lock at ${this.lockPath}`);
      }
      Atomics.wait(parked, 0, 0, 15);
    }
  }

  private releaseLock(): void {
    if (!this.lockHolder) return;
    // Killing sleep closes fd 9; the kernel releases the flock immediately.
    // If this service dies first, the sleep TTL reaps the orphan.
    try {
      this.lockHolder.kill('SIGTERM');
    } catch {
      // already gone
    }
    this.lockHolder = null;
    this.locked = false;
  }

  /**
   * Run `fn` with the cross-process exclusive lock. The durable file is
   * reloaded first, so the handler always settles against state that already
   * includes every mutation committed by the other service entry.
   */
  async withWriteLock<T>(fn: () => T): Promise<T> {
    await this.acquireLockAsync();
    try {
      this.reload();
      return fn();
    } finally {
      this.releaseLock();
    }
  }

  /**
   * Read-only section. The same exclusive lock is taken (handlers are short
   * and fully serialized anyway) plus a reload, making changes committed by
   * the other entry immediately observable through this one.
   */
  async withReadLock<T>(fn: () => T): Promise<T> {
    await this.acquireLockAsync();
    try {
      this.reload();
      return fn();
    } finally {
      this.releaseLock();
    }
  }

  /** durable atomic write; the caller must already hold the exclusive lock */
  private saveLocked(): void {
    const tmp = `${this.file}.tmp`;
    const fd = openSync(tmp, FS.O_WRONLY | FS.O_CREAT | FS.O_TRUNC, 0o644);
    try {
      writeSync(fd, JSON.stringify(this.state));
      fsyncSync(fd); // bytes hit disk before the rename publishes them
    } finally {
      closeSync(fd);
    }
    renameSync(tmp, this.file); // atomic on POSIX
    const dirFd = openSync(this.dir, FS.O_RDONLY);
    try {
      fsyncSync(dirFd); // persist the rename itself
    } finally {
      closeSync(dirFd);
    }
  }

  private confirmedOf(jobId: string): Range[] {
    return this.state.confirmed[jobId] ?? [];
  }

  /** number of independently claimable portions currently held by the queue */
  usedSegments(): number {
    let n = 0;
    for (const s of Object.values(this.state.segments)) if (s.state !== 'closed') n++;
    return n;
  }

  isComplete(jobId: string): boolean {
    const job = this.state.jobs[jobId];
    if (!job) return false;
    return fullyCovers(this.confirmedOf(jobId), job.start, job.end);
  }

  // ------------------------------------------------------------- jobs -----

  createJob(start: number, end: number): Result<{ job: Job; segment: Segment }> {
    if (!Number.isInteger(start) || !Number.isInteger(end) || start < 0 || start > end) {
      return err(400, 'INVALID_RANGE', 'start/end must be integers with 0 <= start <= end');
    }
    if (this.usedSegments() >= this.cfg.maxSegments) {
      return err(409, 'QUEUE_FULL', `queue holds the maximum of ${this.cfg.maxSegments} portions; new jobs are rejected until some work completes or is returned`);
    }
    const now = Date.now();
    const job: Job = { id: randomUUID(), start, end, createdAt: now, completedAt: null };
    const seg: Segment = {
      id: randomUUID(), jobId: job.id, start, end,
      state: 'available', owner: null, epoch: 0, token: null, expiresAt: null,
    };
    this.state.jobs[job.id] = job;
    this.state.segments[seg.id] = seg;
    this.state.confirmed[job.id] = [];
    this.saveLocked();
    return { ok: true, job, segment: seg };
  }

  jobView(jobId: string) {
    const job = this.state.jobs[jobId];
    if (!job) return null;
    const confirmed = this.confirmedOf(jobId);
    return {
      ...job,
      complete: this.isComplete(jobId),
      confirmedCount: countRanges(confirmed),
      confirmedRanges: confirmed,
      segments: Object.values(this.state.segments)
        .filter((s) => s.jobId === jobId)
        .sort((a, b) => a.start - b.start)
        .map((s) => ({
          id: s.id, start: s.start, end: s.end, state: s.state,
          owner: s.owner, epoch: s.epoch, expiresAt: s.expiresAt,
        })),
    };
  }

  tileView(jobId: string, tile: number) {
    const job = this.state.jobs[jobId];
    if (!job || !Number.isInteger(tile)) return null;
    const confirmed = isCovered(this.confirmedOf(jobId), tile);
    return {
      jobId, tile, confirmed,
      value: confirmed ? this.cfg.expected(tile) : null,
    };
  }

  // ------------------------------------------------------------ claims ----

  claim(workerId: string, jobId: string | undefined, leaseMs: number | undefined, claimId?: string):
    Result<{ segment: Segment; token: string; todoRanges: Range[]; takeover: boolean; replayed: boolean }> {
    const now = Date.now();
    const lease = Math.max(100, Math.min(leaseMs ?? this.cfg.defaultLeaseMs, this.cfg.maxLeaseMs));

    // Claim idempotency: if this exact claim request already took effect (the
    // response was lost), replay its original lease through whichever service
    // entry receives the retry -- provided that assignment is still the
    // current epoch of the segment.
    if (claimId) {
      const prior = this.state.claims![claimId];
      if (prior) {
        if (prior.workerId !== workerId) {
          return err(409, 'CLAIM_ID_CONFLICT', `claimId ${claimId} is already bound to worker ${prior.workerId}`);
        }
        const seg = this.state.segments[prior.segmentId];
        if (seg && seg.state === 'leased' && seg.epoch === prior.epoch && seg.token === prior.token) {
          return {
            ok: true, segment: seg, token: prior.token,
            todoRanges: subtractRanges(this.confirmedOf(seg.jobId), seg.start, seg.end),
            takeover: prior.epoch > 1, replayed: true,
          };
        }
        // The assignment has since ended (release/expiry/split); the claim id
        // is consumed, so the retry performs a fresh assignment below.
      }
    }

    const jobCreated = (s: Segment) => this.state.jobs[s.jobId]?.createdAt ?? 0;
    const order = (a: Segment, b: Segment) => jobCreated(a) - jobCreated(b) || a.start - b.start;
    const candidates = Object.values(this.state.segments)
      .filter((s) => s.state !== 'closed' && (!jobId || s.jobId === jobId));
    // Prefer never-claimed portions; otherwise take over an expired lease.
    // Neither changes the portion count, so claims always proceed even when
    // the queue is at its portion limit.
    const pick =
      candidates.filter((s) => s.state === 'available').sort(order)[0] ??
      candidates.filter((s) => s.state === 'leased' && (s.expiresAt ?? 0) <= now).sort(order)[0];
    if (!pick) return err(404, 'NO_WORK', 'no claimable portions right now');
    const takeover = pick.state === 'leased';
    pick.state = 'leased';
    pick.owner = workerId;
    pick.epoch += 1; // ends the previous assignment: old tokens die here
    pick.token = randomUUID();
    pick.expiresAt = now + lease;
    if (claimId) {
      this.state.claims![claimId] = {
        claimId, workerId, segmentId: pick.id, epoch: pick.epoch, token: pick.token, at: now,
      };
    }
    this.saveLocked();
    return {
      ok: true,
      segment: pick,
      token: pick.token,
      todoRanges: subtractRanges(this.confirmedOf(pick.jobId), pick.start, pick.end),
      takeover,
      replayed: false,
    };
  }

  segmentView(segmentId: string, token: string | undefined) {
    const seg = this.state.segments[segmentId];
    if (!seg) return null;
    const now = Date.now();
    return {
      id: seg.id, jobId: seg.jobId, start: seg.start, end: seg.end,
      state: seg.state, owner: seg.owner, epoch: seg.epoch, expiresAt: seg.expiresAt,
      tokenValid: token !== undefined && seg.state === 'leased' && seg.token === token,
      leaseValid: seg.state === 'leased' && (seg.expiresAt ?? 0) > now,
      todoRanges: subtractRanges(this.confirmedOf(seg.jobId), seg.start, seg.end),
    };
  }

  release(segmentId: string, token: string): Result<{ segment: Segment }> {
    const seg = this.state.segments[segmentId];
    if (!seg) return err(404, 'UNKNOWN_SEGMENT', 'no such segment');
    if (seg.state !== 'leased' || seg.token !== token) {
      return err(403, 'STALE_TOKEN', 'this assignment is no longer current');
    }
    seg.state = 'available';
    seg.owner = null;
    seg.token = null;
    seg.expiresAt = null;
    this.saveLocked();
    return { ok: true, segment: seg };
  }

  // -------------------------------------------------------- submissions ---

  submit(segmentId: string, token: string, batchId: string, results: Array<{ tile: number; value: string }>):
    Result<{ batchId: string; replay: boolean; outcome: BatchOutcome; jobComplete: boolean }> {
    const seg = this.state.segments[segmentId];
    if (!seg) return err(404, 'UNKNOWN_SEGMENT', 'no such segment');
    if (!Array.isArray(results)) return err(400, 'BAD_BODY', 'results must be an array');
    if (results.length > this.cfg.maxBatchSize) {
      return err(413, 'BATCH_TOO_LARGE', `batches are limited to ${this.cfg.maxBatchSize} results`);
    }
    const bodyHash = createHash('sha256').update(JSON.stringify(results)).digest('hex');

    // Idempotent replay: an already-applied batch returns its recorded outcome
    // verbatim, even if the lease has since expired or changed hands. This is
    // what a client retries after a lost response.
    const prior = this.state.batches[batchId];
    if (prior) {
      if (prior.bodyHash !== bodyHash) {
        return err(409, 'BATCH_MISMATCH', `batchId ${batchId} was already used with a different body`);
      }
      return { ok: true, batchId, replay: true, outcome: prior.outcome, jobComplete: this.isComplete(seg.jobId) };
    }

    // Eligibility is bound to the current assignment of these tiles.
    if (seg.state !== 'leased' || seg.token !== token) {
      return err(403, 'STALE_TOKEN', 'this assignment is no longer current; re-claim the tiles and resubmit under the new token');
    }
    if ((seg.expiresAt ?? 0) <= Date.now()) {
      return err(403, 'LEASE_EXPIRED', 'the lease has expired; re-claim the tiles and resubmit under the new token');
    }

    const job = this.state.jobs[seg.jobId];
    const outcome: BatchOutcome = { confirmed: [], alreadyConfirmed: [], rejected: [] };
    let ranges = this.confirmedOf(seg.jobId);
    const toConfirm: number[] = [];
    for (const r of results) {
      const t = r?.tile;
      if (!Number.isInteger(t) || t < job.start || t > job.end) {
        outcome.rejected.push({ tile: t, reason: 'INVALID_TILE' });
        continue;
      }
      if (t < seg.start || t > seg.end) {
        // e.g. a split took effect before this submission: the tail no longer
        // belongs to this lease.
        outcome.rejected.push({ tile: t, reason: 'NOT_COVERED' });
        continue;
      }
      if (typeof r.value !== 'string' || r.value !== this.cfg.expected(t)) {
        outcome.rejected.push({ tile: t, reason: 'MISMATCH' });
        continue;
      }
      if (isCovered(ranges, t)) {
        outcome.alreadyConfirmed.push(t); // each result counts exactly once
        continue;
      }
      toConfirm.push(t);
      outcome.confirmed.push(t);
    }
    toConfirm.sort((a, b) => a - b);
    for (const t of toConfirm) ranges = insertRange(ranges, t, t);
    this.state.confirmed[seg.jobId] = ranges;

    this.state.batches[batchId] = {
      batchId, segmentId, epoch: seg.epoch, workerId: seg.owner ?? 'unknown',
      bodyHash, outcome, at: Date.now(),
    };

    // Completion sweep: a job is complete only once every tile of the original
    // range is durably confirmed; its portions then free their claim slots.
    if (fullyCovers(ranges, job.start, job.end)) {
      job.completedAt ??= Date.now();
      for (const s of Object.values(this.state.segments)) {
        if (s.jobId === job.id && s.state !== 'closed') {
          s.state = 'closed';
          s.owner = null;
          s.token = null;
          s.expiresAt = null;
        }
      }
    }
    this.saveLocked();
    return { ok: true, batchId, replay: false, outcome, jobComplete: this.isComplete(seg.jobId) };
  }

  batchView(batchId: string) {
    return this.state.batches[batchId] ?? null;
  }

  // ---------------------------------------------------------- scheduling --

  /**
   * Split the not-yet-confirmed tail of a segment into a new available
   * portion that idle workers can claim immediately. The original lease keeps
   * covering the retained head. If the requested cut point is already
   * confirmed, the cut advances to the first unconfirmed tile; if nothing
   * unconfirmed remains from the cut point onward, the split conflicts.
   */
  split(segmentId: string, fromTile: number):
    Result<{ retained: Segment; spawned: Segment }> {
    const seg = this.state.segments[segmentId];
    if (!seg) return err(404, 'UNKNOWN_SEGMENT', 'no such segment');
    if (!Number.isInteger(fromTile)) return err(400, 'BAD_BODY', 'fromTile must be an integer');
    if (seg.state === 'closed') return err(409, 'SEGMENT_CLOSED', 'segment is closed');
    if (seg.state === 'leased' && (seg.expiresAt ?? 0) <= Date.now()) {
      return err(409, 'LEASE_EXPIRED', 'lease already expired; an expired portion is taken over via claims, not split');
    }
    if (this.usedSegments() >= this.cfg.maxSegments) {
      return err(409, 'QUEUE_FULL', `queue holds the maximum of ${this.cfg.maxSegments} portions; split would add another`);
    }
    const lo = Math.max(fromTile, seg.start);
    if (lo > seg.end) return err(409, 'SPLIT_CONFLICT', 'split point is beyond the segment end');
    const cut = firstUncovered(this.confirmedOf(seg.jobId), lo, seg.end);
    if (cut === null) {
      return err(409, 'SPLIT_CONFLICT', 'everything from the split point onward is already confirmed');
    }
    if (cut === seg.start) {
      return err(409, 'SPLIT_CONFLICT', 'split point at segment start: nothing to retain');
    }
    const tail: Segment = {
      id: randomUUID(), jobId: seg.jobId, start: cut, end: seg.end,
      state: 'available', owner: null, epoch: 0, token: null, expiresAt: null,
    };
    seg.end = cut - 1;
    this.state.segments[tail.id] = tail;
    this.saveLocked();
    return { ok: true, retained: seg, spawned: tail };
  }

  /**
   * Hand a split-out portion's remaining work back to the still-valid front
   * lease, releasing one claim slot. Results already confirmed in the tail
   * stay valid even if the front segment still has gaps.
   */
  returnToFront(segmentId: string): Result<{ front: Segment; removed: string }> {
    const seg = this.state.segments[segmentId];
    if (!seg) return err(404, 'UNKNOWN_SEGMENT', 'no such segment');
    if (seg.state === 'closed') return err(409, 'SEGMENT_CLOSED', 'segment is closed');
    const now = Date.now();
    const front = Object.values(this.state.segments).find(
      (s) => s.jobId === seg.jobId && s.end === seg.start - 1 && s.state === 'leased' && (s.expiresAt ?? 0) > now,
    );
    if (!front) {
      return err(409, 'NO_VALID_FRONT', 'no still-valid front lease adjacent to this portion');
    }
    front.end = seg.end; // front lease now covers the returned remainder
    delete this.state.segments[seg.id];
    this.saveLocked();
    return { ok: true, front, removed: seg.id };
  }

  // -------------------------------------------------------------- misc ----

  stats() {
    return {
      segmentsUsed: this.usedSegments(),
      maxSegments: this.cfg.maxSegments,
      jobs: Object.keys(this.state.jobs).length,
      segments: Object.keys(this.state.segments).length,
      batches: Object.keys(this.state.batches).length,
    };
  }
}
