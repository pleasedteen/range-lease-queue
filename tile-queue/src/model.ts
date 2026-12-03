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
// synchronously rewrites one JSON file atomically (tmp + rename). A restart
// simply reloads it: confirmed results, current assignments and unexpired
// leases all survive.

import { existsSync, mkdirSync, readFileSync, renameSync, writeFileSync } from 'node:fs';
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

/**
 * normal portions partition a job into disjoint ranges.
 * racing portions overlap the still-live lease of a slow portion: they are
 * dispatched by the scheduler's "slow portion race" so an idle worker can
 * confirm the same unconfirmed tail in parallel. A racing portion occupies a
 * normal queue slot and is deleted as soon as its whole range is confirmed (by
 * either party) or its lease expires -- the overlapped original lease keeps
 * covering the range, so deleting it never loses work.
 */
export type SegmentKind = 'normal' | 'racing';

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
  kind: SegmentKind; // 'racing' for overlapping race tails; absent/'normal' in older state files
  raceOf: string | null; // racing portions only: id of the overlapped original portion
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

export interface State {
  jobs: Record<string, Job>;
  segments: Record<string, Segment>;
  confirmed: Record<string, Range[]>; // jobId -> merged inclusive ranges
  batches: Record<string, BatchRecord>; // batchId -> recorded outcome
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
  readonly cfg: StoreConfig;

  constructor(dir: string, cfg: StoreConfig) {
    this.dir = dir;
    this.cfg = cfg;
    mkdirSync(dir, { recursive: true });
    this.file = join(dir, 'state.json');
    if (existsSync(this.file)) {
      this.state = JSON.parse(readFileSync(this.file, 'utf8')) as State;
      // state files written before slow-portion races lack the new fields
      for (const s of Object.values(this.state.segments)) {
        s.kind ??= 'normal';
        s.raceOf ??= null;
      }
    } else {
      this.state = { jobs: {}, segments: {}, confirmed: {}, batches: {} };
      this.save();
    }
  }

  private save(): void {
    const tmp = `${this.file}.tmp`;
    writeFileSync(tmp, JSON.stringify(this.state));
    renameSync(tmp, this.file); // atomic on POSIX
  }

  private confirmedOf(jobId: string): Range[] {
    return this.state.confirmed[jobId] ?? [];
  }

  /** number of independently claimable portions currently held by the queue.
   *  A racing portion whose lease has already expired stops counting even
   *  before its next sweep, since an idle claim will delete it. */
  usedSegments(): number {
    const now = Date.now();
    let n = 0;
    for (const s of Object.values(this.state.segments)) {
      if (s.state === 'closed') continue;
      if (s.kind === 'racing' && s.state === 'leased' && (s.expiresAt ?? 0) <= now) continue;
      n++;
    }
    return n;
  }

  /**
   * Delete racing portions whose work is gone or whose lease is over:
   *   - the whole range is now confirmed (by either side) -- its slot frees
   *     immediately; the job-complete sweep closes everything anyway
   *   - the lease expired -- an overlapping portion with no valid lease has
   *     no further use; the original lease keeps covering the same range
   *  Returns the ids of the removed portions.
   */
  sweepRacing(): string[] {
    const now = Date.now();
    const removed: string[] = [];
    for (const s of Object.values(this.state.segments)) {
      if (s.kind !== 'racing') continue;
      const fullyConfirmed = fullyCovers(this.confirmedOf(s.jobId), s.start, s.end);
      const leaseGone = s.state === 'leased' && (s.expiresAt ?? 0) <= now;
      if (fullyConfirmed || leaseGone) {
        delete this.state.segments[s.id];
        removed.push(s.id);
      }
    }
    if (removed.length > 0) this.save();
    return removed;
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
      kind: 'normal', raceOf: null,
    };
    this.state.jobs[job.id] = job;
    this.state.segments[seg.id] = seg;
    this.state.confirmed[job.id] = [];
    this.save();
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
          kind: s.kind, raceOf: s.raceOf,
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

  claim(workerId: string, jobId: string | undefined, leaseMs: number | undefined):
    Result<{ segment: Segment; token: string; todoRanges: Range[]; takeover: boolean }> {
    // Racing portions whose lease ran out are reclaimed here: they free their
    // slots before anything is picked, while the overlapped original lease
    // continues covering exactly the same tiles.
    this.sweepRacing();
    const now = Date.now();
    const lease = Math.max(100, Math.min(leaseMs ?? this.cfg.defaultLeaseMs, this.cfg.maxLeaseMs));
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
    this.save();
    return {
      ok: true,
      segment: pick,
      token: pick.token,
      todoRanges: subtractRanges(this.confirmedOf(pick.jobId), pick.start, pick.end),
      takeover,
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
    this.save();
    this.sweepRacing(); // a racing tail fully confirmed elsewhere may be releasable now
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
    this.save();
    // Racing portions free their slot as soon as their whole range is
    // confirmed (by either party) -- on job completion they were closed
    // above and the sweep simply removes them.
    this.sweepRacing();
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
    if (seg.kind === 'racing') {
      return err(409, 'RACE_CONFLICT', 'racing portions cannot be split further');
    }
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
      kind: 'normal', raceOf: null,
    };
    seg.end = cut - 1;
    this.state.segments[tail.id] = tail;
    this.save();
    return { ok: true, retained: seg, spawned: tail };
  }

  /**
   * Start a slow-portion race: dispatch the not-yet-confirmed tail of a leased
   * portion as a NEW overlapping racing portion that idle workers can claim.
   *
   * Unlike a split, the original lease is left completely untouched and keeps
   * covering its whole original range -- both sides may therefore confirm the
   * same tiles. Each tile counts on its first valid confirmation only (the
   * shared confirmed ranges deduplicate), so either side going offline leaves
   * the other able to finish the overlap as long as its own lease is valid.
   *
   * The racing portion occupies one normal queue slot. It is deleted (slot
   * released) once its whole range is confirmed by either side, or once its
   * lease expires. The job only completes when the original range is fully
   * confirmed.
   */
  startRace(segmentId: string, fromTile: number | undefined):
    Result<{ original: Segment; racing: Segment }> {
    const seg = this.state.segments[segmentId];
    if (!seg) return err(404, 'UNKNOWN_SEGMENT', 'no such segment');
    if (seg.kind === 'racing') {
      return err(409, 'RACE_CONFLICT', 'a racing portion cannot itself be raced');
    }
    if (seg.state !== 'leased') {
      return err(409, 'RACE_CONFLICT', 'races are dispatched from a currently leased portion');
    }
    if ((seg.expiresAt ?? 0) <= Date.now()) {
      return err(409, 'LEASE_EXPIRED', 'the lease to race against has already expired; claim the portion instead');
    }
    // At most one overlapping race per portion keeps the overlap graph flat.
    const alreadyRacing = Object.values(this.state.segments)
      .some((s) => s.raceOf === seg.id && s.state !== 'closed');
    if (alreadyRacing) {
      return err(409, 'RACE_CONFLICT', 'this portion already has an active racing tail');
    }
    if (this.usedSegments() >= this.cfg.maxSegments) {
      return err(409, 'QUEUE_FULL', `queue holds the maximum of ${this.cfg.maxSegments} portions; the racing tail would add another`);
    }
    const lo = Math.max(fromTile ?? seg.start, seg.start);
    if (!Number.isInteger(lo) || lo > seg.end) {
      return err(409, 'RACE_CONFLICT', 'race start point is beyond the portion end');
    }
    const cut = firstUncovered(this.confirmedOf(seg.jobId), lo, seg.end);
    if (cut === null) {
      return err(409, 'RACE_CONFLICT', 'nothing unconfirmed remains in this portion; nothing to race');
    }
    const racing: Segment = {
      id: randomUUID(), jobId: seg.jobId, start: cut, end: seg.end,
      state: 'available', owner: null, epoch: 0, token: null, expiresAt: null,
      kind: 'racing', raceOf: seg.id,
    };
    this.state.segments[racing.id] = racing;
    this.save();
    return { ok: true, original: seg, racing };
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
    if (seg.kind === 'racing') {
      return err(409, 'RACE_CONFLICT', 'racing portions overlap rather than partition; use release or let the race finish/expire');
    }
    const now = Date.now();
    const front = Object.values(this.state.segments).find(
      (s) => s.jobId === seg.jobId && s.end === seg.start - 1 && s.state === 'leased' && (s.expiresAt ?? 0) > now,
    );
    if (!front) {
      return err(409, 'NO_VALID_FRONT', 'no still-valid front lease adjacent to this portion');
    }
    front.end = seg.end; // front lease now covers the returned remainder
    delete this.state.segments[seg.id];
    this.save();
    return { ok: true, front, removed: seg.id };
  }

  // -------------------------------------------------------------- misc ----

  stats() {
    let racing = 0;
    for (const s of Object.values(this.state.segments)) {
      if (s.kind === 'racing' && s.state !== 'closed') racing++;
    }
    return {
      segmentsUsed: this.usedSegments(),
      maxSegments: this.cfg.maxSegments,
      jobs: Object.keys(this.state.jobs).length,
      segments: Object.keys(this.state.segments).length,
      racingPortions: racing,
      batches: Object.keys(this.state.batches).length,
    };
  }
}
