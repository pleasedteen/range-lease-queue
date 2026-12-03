// Worker process. Claims portions of the queue, computes tile values from the
// project fixture, and submits them in batches. Computed values are cached
// locally, so after losing and re-claiming an assignment the worker resubmits
// still-unconfirmed tiles under the new token without recomputing.
//
// Usage:
//   node src/worker.ts --server http://127.0.0.1:8641 --worker-id w1 \
//        [--fixture fixtures/project-fixture.json] [--job-id <id>] \
//        [--lease-ms 30000] [--batch-size 25] [--max-inflight 4] \
//        [--steps '<json>' | @file]
//
// With no --steps the worker runs its default loop: claim -> submit everything
// -> release, until the queue reports NO_WORK. For scripted scenarios a JSON
// list of steps can be supplied:
//   {"claim": {}}                 claim one portion (optional leaseMs/jobId)
//   {"submitN": 10}               submit the next N unconfirmed tiles
//   {"submitAll": true}           submit every unconfirmed tile in the portion
//   {"computeN": 10}              precompute (cache) the next N tiles
//   {"expectStatus": 403}         (on submitN/staleSubmit) require this HTTP status
//   {"sleep": 1000}               pause (simulates a slow/stuck renderer)
//   {"waitFile": "/tmp/go"}       pause until the file appears
//   {"requery": true}             refresh current coverage/validity from the service
//   {"staleSubmit": 3}            submit N tiles with the *previous* token
//   {"dropSubmits": 6}            fault injection: abandon the next N submission
//                                 attempts before they reach the service
//   {"release": true}             hand the portion back as available
//   {"loop": true}                claim/submit/release until NO_WORK

import { existsSync } from 'node:fs';
import { readFile } from 'node:fs/promises';
import { randomUUID } from 'node:crypto';
import { loadFixture, expectedValue, type Fixture } from './fixture.ts';
import type { Range } from './model.ts';

// ---------------------------------------------------------------- args -----

function parseArgs(argv: string[]): Record<string, string> {
  const out: Record<string, string> = {};
  for (let i = 0; i < argv.length; i++) {
    const a = argv[i];
    if (a.startsWith('--')) {
      const key = a.slice(2);
      const next = argv[i + 1];
      if (next !== undefined && !next.startsWith('--')) {
        out[key] = next;
        i++;
      } else {
        out[key] = 'true';
      }
    }
  }
  return out;
}

const args = parseArgs(process.argv.slice(2));
const SERVER = (args.server ?? 'http://127.0.0.1:8641').replace(/\/$/, '');
const WORKER_ID = args['worker-id'] ?? `w-${process.pid}`;
const FIXTURE_PATH = args.fixture ?? './fixtures/project-fixture.json';
const JOB_ID = args['job-id'];
const LEASE_MS = args['lease-ms'] ? Number(args['lease-ms']) : undefined;
const BATCH_SIZE = Math.max(1, Number(args['batch-size'] ?? 25));
/** upper bound on computed-but-unacknowledged tile batches per worker */
const MAX_INFLIGHT = Math.max(1, Number(args['max-inflight'] ?? 4));
/** a batch stuck for this long stops further batches from being produced */
const STALL_TIMEOUT_MS = Number(args['stall-timeout-ms'] ?? 8000);

function log(msg: string): void {
  console.log(`[${WORKER_ID}] ${msg}`);
}

function sleep(ms: number): Promise<void> {
  return new Promise((r) => setTimeout(r, ms));
}

// ------------------------------------------------------------ http ---------

interface ApiReply {
  status: number;
  body: any;
}

async function api(method: string, path: string, body?: unknown): Promise<ApiReply> {
  const res = await fetch(`${SERVER}${path}`, {
    method,
    headers: { 'content-type': 'application/json' },
    body: body === undefined ? undefined : JSON.stringify(body),
  });
  const text = await res.text();
  let parsed: any = null;
  try {
    parsed = text ? JSON.parse(text) : null;
  } catch {
    parsed = { raw: text };
  }
  return { status: res.status, body: parsed };
}

/** POST that tolerates lost responses: network failures retry the identical
 *  body (same batchId), and the service deduplicates it. */
async function apiWithRetry(method: string, path: string, body?: unknown): Promise<ApiReply> {
  let lastErr: unknown = null;
  for (let attempt = 0; attempt < 6; attempt++) {
    try {
      return await api(method, path, body);
    } catch (e) {
      lastErr = e;
      await sleep(80 * (attempt + 1));
    }
  }
  throw lastErr instanceof Error ? lastErr : new Error(String(lastErr));
}

// ------------------------------------------------------------ worker -------

class LeaseLost extends Error {
  readonly status: number;
  readonly code: string;
  constructor(status: number, code: string) {
    super(`lease lost (${status} ${code})`);
    this.status = status;
    this.code = code;
  }
}

interface Lease {
  segmentId: string;
  token: string;
  start: number;
  end: number;
  /** unconfirmed ranges handed to us by the service, not yet taken */
  todo: Range[];
  /** next tile position to ask the service about; advances by interval only */
  scanFrom: number;
  /** true iff the service reported nothing pending at/after scanFrom */
  todoComplete: boolean;
}

class Worker {
  readonly fixture: Fixture = loadFixture(FIXTURE_PATH);
  /** locally computed results, reusable across re-claims ("新归属复用") */
  readonly cache = new Map<number, string>();
  lease: Lease | null = null;
  prevToken: string | null = null;
  /** per-process run id + monotonic sequence => unique, retry-safe batch ids */
  readonly runId = randomUUID().slice(0, 8);
  batchSeq = 0;
  /** fault injection: abandon this many submissions before the service sees them */
  stallRemaining = 0;
  /** a splash of NOT_COVERED means the assignment's extent moved under us */
  needsRequery = false;

  valueFor(tile: number): string {
    let v = this.cache.get(tile);
    if (v === undefined) {
      v = expectedValue(this.fixture, tile);
      this.cache.set(tile, v);
    }
    return v;
  }

  private static countTiles(ranges: Range[]): number {
    let n = 0;
    for (const [a, b] of ranges) n += b - a + 1;
    return n;
  }

  async claim(overrides: { leaseMs?: number; jobId?: string } = {}): Promise<boolean> {
    const { status, body } = await apiWithRetry('POST', '/claims', {
      workerId: WORKER_ID,
      jobId: overrides.jobId ?? JOB_ID,
      leaseMs: overrides.leaseMs ?? LEASE_MS,
    });
    if (status === 404) {
      log('no work available');
      return false;
    }
    if (status !== 201) throw new Error(`claim failed: ${status} ${JSON.stringify(body)}`);
    if (this.lease) this.prevToken = this.lease.token;
    this.lease = {
      segmentId: body.segment.id,
      token: body.token,
      start: body.segment.start,
      end: body.segment.end,
      todo: body.todoRanges ?? [],
      scanFrom: body.todoCursor ?? body.segment.end + 1,
      todoComplete: body.todoComplete ?? false,
    };
    log(
      `${body.takeover ? 'took over' : 'claimed'} seg ${body.segment.id.slice(0, 8)} ` +
      `[${body.segment.start}, ${body.segment.end}] epoch=${body.segment.epoch} ` +
      `todo=${Worker.countTiles(this.lease.todo)} cursor=${body.todoCursor ?? '-'} ` +
      `complete=${this.lease.todoComplete}`,
    );
    return true;
  }

  /** Fetch the todo page starting at scanFrom. Continuation advances strictly
   *  by interval (scanFrom = the page cursor), so handled ranges are never
   *  re-paged even when the job's confirmed set is heavily fragmented. */
  private async refill(): Promise<boolean> {
    const l = this.lease;
    if (!l || l.todoComplete) return false;
    if (l.todo.length > 0) return true;
    await this.fetchPage(l.scanFrom);
    return this.lease !== null && this.lease.todo.length > 0;
  }

  /** pull up to n tiles off the current todo list, paging forward as needed */
  private async take(n: number): Promise<number[]> {
    const out: number[] = [];
    if (!this.lease) return out;
    while (out.length < n) {
      const l = this.lease;
      if (!l) break;
      if (l.todo.length === 0 && !(await this.refill())) break;
      if (l.todo.length === 0) break;
      const [a, b] = l.todo[0];
      const got = Math.min(n - out.length, b - a + 1);
      for (let t = a; t < a + got; t++) out.push(t);
      if (got === b - a + 1) l.todo.shift();
      else l.todo[0] = [a + got, b];
    }
    return out;
  }

  /** put tiles back at the front of the todo list after a failed attempt */
  private requeue(tiles: number[]): void {
    const l = this.lease;
    if (!l) return;
    const ranges: Range[] = [];
    for (const t of [...tiles].sort((a, b) => a - b)) {
      if (t < l.start || t > l.end) continue;
      const last = ranges[ranges.length - 1];
      if (last && last[1] + 1 === t) last[1] = t;
      else ranges.push([t, t]);
    }
    if (ranges.length === 0) return;
    l.todo = [...ranges, ...l.todo];
    l.todoComplete = false;
  }

  async submitTiles(tiles: number[], opts: { token?: string; expectStatus?: number } = {}): Promise<void> {
    const l = this.lease;
    if (!l) throw new Error('no active claim');
    for (let i = 0; i < tiles.length; i += BATCH_SIZE) {
      const chunk = tiles.slice(i, i + BATCH_SIZE).filter((t) => t >= l.start && t <= l.end);
      if (chunk.length === 0) continue;
      // Fault injection: a submission that stalls before taking effect at the
      // service. The tiles go back on the queue; later batches under the same
      // lease are free to confirm other ranges meanwhile.
      if (this.stallRemaining > 0 && opts.token === undefined && opts.expectStatus === undefined) {
        this.stallRemaining--;
        log(`batch ${chunk.length} tiles from ${chunk[0]} stalled: not (yet) effective server-side`);
        await sleep(STALL_TIMEOUT_MS);
        this.requeue(chunk);
        continue;
      }
      const results = chunk.map((tile) => ({ tile, value: this.valueFor(tile) }));
      const batchId = `${WORKER_ID}:${this.runId}:${this.batchSeq++}`;
      const { status, body } = await apiWithRetry('POST', `/segments/${l.segmentId}/submissions`, {
        token: opts.token ?? l.token,
        batchId,
        results,
      });
      if (opts.expectStatus !== undefined) {
        if (status !== opts.expectStatus) {
          throw new Error(`expected HTTP ${opts.expectStatus} but got ${status}: ${JSON.stringify(body)}`);
        }
        log(`batch ${batchId} -> HTTP ${status} ${body?.error ?? ''} (as expected)`);
        continue;
      }
      if (status === 403) throw new LeaseLost(status, body?.error ?? 'FORBIDDEN');
      if (status !== 200) throw new Error(`submit failed: ${status} ${JSON.stringify(body)}`);
      const o = body.outcome;
      const cached = chunk.filter((t) => this.cache.has(t)).length;
      if (o.rejected.some((r: any) => r.reason === 'NOT_COVERED')) this.needsRequery = true;
      log(
        `batch ${batchId} ${body.replay ? '(replay) ' : ''}confirmed=${o.confirmed.length} ` +
        `already=${o.alreadyConfirmed.length} rejected=${o.rejected.length} cached=${cached}`,
      );
      if (o.rejected.length > 0) log(`  rejected: ${JSON.stringify(o.rejected)}`);
    }
  }

  /** precompute (and cache) values for the next n todo tiles without
   *  consuming them — a renderer typically computes ahead of submitting */
  computeN(n: number): void {
    const l = this.lease;
    if (!l) return;
    let count = 0;
    for (const [a, b] of l.todo) {
      for (let t = a; t <= b && count < n; t++, count++) this.valueFor(t);
      if (count >= n) break;
    }
    log(`precomputed ${count} tiles (cache=${this.cache.size})`);
  }

  async submitN(n: number, opts: { expectStatus?: number } = {}): Promise<void> {
    const tiles = await this.take(n);
    if (tiles.length === 0) {
      log('nothing left to submit in this portion');
      return;
    }
    await this.submitTiles(tiles, opts);
  }

  /** Submit until nothing is pending under the current assignment. Batches are
   *  produced concurrently, but never more than MAX_INFLIGHT at a time, so a
   *  persistently stalled batch caps the computed-but-unconfirmed work. After
   *  a drain, the assignment is reconciled from its start (a split, a return or
   *  a restart may have changed its extent) and any remaining gaps are paged
   *  in and filled. */
  async submitAll(): Promise<void> {
    for (;;) {
      await this.drain();
      this.needsRequery = false;
      await this.requery();
      const l = this.lease;
      if (!l || (l.todo.length === 0 && l.todoComplete)) return;
    }
  }

  /** Produce and submit batches with a fixed in-flight ceiling. A batch that
   *  stalls before taking effect puts its tiles back on the queue; the loop
   *  then keeps serving the other pending ranges (and later retries the gap). */
  private async drain(): Promise<void> {
    const pending = new Set<Promise<void>>();
    let firstError: unknown = null;
    const launch = (tiles: number[]): void => {
      const p: Promise<void> = this.submitTiles(tiles)
        .catch((e) => {
          firstError ??= e;
        })
        .finally(() => pending.delete(p));
      pending.add(p);
    };
    for (;;) {
      if (firstError) break;
      if (this.needsRequery) break;
      if (pending.size >= MAX_INFLIGHT) {
        log(`pipeline full: inflight=${pending.size} cap=${MAX_INFLIGHT * BATCH_SIZE} tiles (in-flight work bounded)`);
        await Promise.race(pending);
        continue;
      }
      const tiles = await this.take(BATCH_SIZE);
      if (tiles.length === 0) {
        // Nothing left to take now; a stalled batch may requeue tiles when
        // it gives up, so settle one before concluding the drain is done.
        if (pending.size === 0) break;
        await Promise.race(pending);
        continue;
      }
      launch(tiles);
      if (pending.size >= MAX_INFLIGHT) {
        // In-flight work has a fixed ceiling: only step forward once an earlier
        // batch settles (or stalls long enough for its tiles to be requeued).
        log(`inflight=${pending.size} cap=${MAX_INFLIGHT} batches (stalled-first-batch bounded)`);
        await Promise.race(pending);
      }
    }
    await Promise.allSettled([...pending]);
    if (firstError) throw firstError;
  }

  /** Fetch one bounded todo page starting at `from` and adopt it as the
   *  current view of the lease (extent, pending ranges and cursor). */
  private async fetchPage(from: number): Promise<void> {
    const l = this.lease;
    if (!l) throw new Error('no active claim');
    const { status, body } = await apiWithRetry(
      'GET', `/segments/${l.segmentId}?token=${encodeURIComponent(l.token)}&from=${from}`);
    if (status !== 200) throw new Error(`todo page failed: ${status} ${JSON.stringify(body)}`);
    l.start = body.start;
    l.end = body.end;
    l.todo = (body.todoRanges ?? []).filter(([a, b]: Range) => b >= l.start && a <= l.end);
    l.scanFrom = body.todoCursor ?? (body.end + 1);
    l.todoComplete = body.todoComplete ?? l.todo.length === 0;
    log(
      `page from=${from} -> [${body.start}, ${body.end}] ranges=${l.todo.length} ` +
      `todo=${Worker.countTiles(l.todo)} cursor=${body.todoCursor ?? '-'} complete=${l.todoComplete}`,
    );
  }

  /** Reconcile with the current assignment. After a split cut, a return-to-front
   *  or a restart the portion's extent may have moved in either direction, so
   *  the local view is re-anchored at the assignment's start and the gaps it
   *  now covers are paged back in. Pages stay bounded (the service emits at most
   *  TODO_PAGE_RANGES pending intervals per page), so this never produces a
   *  full gap list; already-confirmed tiles are simply absent from the pages. */
  async requery(): Promise<void> {
    const l = this.lease;
    if (!l) throw new Error('no active claim');
    const prevStart = l.start;
    const prevEnd = l.end;
    await this.fetchPage(l.start);
    const l2 = this.lease!;
    // The page may itself re-anchor scanFrom; record whether the extent moved.
    const moved = l2.start !== prevStart || l2.end !== prevEnd;
    log(
      `requery seg ${l2.segmentId.slice(0, 8)} -> [${l2.start}, ${l2.end}] moved=${moved} ` +
      `todo=${Worker.countTiles(l2.todo)} cursor=${l2.scanFrom <= l2.end ? l2.scanFrom : '-'} ` +
      `complete=${l2.todoComplete}`,
    );
  }

  /** resubmit tiles under the *previous* token: must be rejected, because
   *  eligibility died with the old assignment */
  async staleSubmit(n: number, expectStatus: number): Promise<void> {
    const token = this.prevToken ?? 'no-previous-token';
    const l = this.lease;
    if (!l) throw new Error('no active claim');
    const tiles: number[] = [];
    for (const [a, b] of l.todo) {
      for (let t = a; t <= b && tiles.length < n; t++) tiles.push(t);
      if (tiles.length >= n) break;
    }
    if (tiles.length === 0) tiles.push(l.start);
    await this.submitTiles(tiles, { token, expectStatus });
  }

  async release(): Promise<void> {
    const l = this.lease;
    if (!l) return;
    const { status, body } = await apiWithRetry('POST', `/segments/${l.segmentId}/release`, { token: l.token });
    if (status === 200) log(`released seg ${l.segmentId.slice(0, 8)}`);
    else log(`release -> ${status} ${body?.error ?? ''}`);
    this.prevToken = l.token;
    this.lease = null;
  }

  async loop(): Promise<void> {
    for (let claims = 0; claims < 50; claims++) {
      if (!(await this.claim())) return;
      if (this.lease && this.lease.todo.length === 0 && this.lease.todoComplete) {
        log('portion already fully confirmed; releasing');
        await this.release();
        return;
      }
      try {
        await this.submitAll();
      } catch (e) {
        if (e instanceof LeaseLost) {
          log(`${e.message}; will re-claim and continue from local cache`);
          continue;
        }
        throw e;
      }
      await this.release();
    }
    throw new Error('claim loop exceeded safety bound');
  }
}

// ------------------------------------------------------------ steps --------

async function waitForFile(path: string, timeoutMs: number): Promise<void> {
  const deadline = Date.now() + timeoutMs;
  while (Date.now() < deadline) {
    if (existsSync(path)) return;
    await sleep(50);
  }
  throw new Error(`timed out waiting for ${path}`);
}

async function runSteps(worker: Worker, steps: any[]): Promise<void> {
  for (const step of steps) {
    if ('claim' in step) {
      const ok = await worker.claim(typeof step.claim === 'object' ? step.claim : {});
      if (!ok) return;
    } else if ('submitN' in step) {
      await worker.submitN(Number(step.submitN), { expectStatus: step.expectStatus });
    } else if ('computeN' in step) {
      worker.computeN(Number(step.computeN));
    } else if ('submitAll' in step) {
      await worker.submitAll();
    } else if ('sleep' in step) {
      await sleep(Number(step.sleep));
    } else if ('waitFile' in step) {
      await waitForFile(String(step.waitFile), Number(step.timeoutMs ?? 30_000));
    } else if ('requery' in step) {
      await worker.requery();
    } else if ('dropSubmits' in step) {
      worker.stallRemaining = Number(step.dropSubmits);
      log(`fault injection armed: next ${worker.stallRemaining} submission attempt(s) will stall`);
    } else if ('staleSubmit' in step) {
      await worker.staleSubmit(Number(step.staleSubmit), Number(step.expectStatus ?? 403));
    } else if ('release' in step) {
      await worker.release();
    } else if ('loop' in step) {
      await worker.loop();
    } else {
      throw new Error(`unknown step ${JSON.stringify(step)}`);
    }
  }
}

// ------------------------------------------------------------- main --------

async function main(): Promise<void> {
  let steps: any[];
  if (args.steps) {
    const raw = args.steps.startsWith('@') ? await readFile(args.steps.slice(1), 'utf8') : args.steps;
    steps = JSON.parse(raw);
  } else {
    steps = [{ loop: true }];
  }
  const worker = new Worker();
  await runSteps(worker, steps);
  log('done');
}

main().then(
  () => process.exit(0),
  (e) => {
    log(`FAILED: ${e instanceof Error ? e.message : String(e)}`);
    process.exit(1);
  },
);
