// Worker process. Claims portions of the queue, computes tile values from the
// project fixture, and submits them in batches. Computed values are cached
// locally, so after losing and re-claiming an assignment the worker resubmits
// still-unconfirmed tiles under the new token without recomputing.
//
// Usage:
//   node src/worker.ts --server http://127.0.0.1:8641 --worker-id w1 \
//        [--fixture fixtures/project-fixture.json] [--job-id <id>] \
//        [--lease-ms 30000] [--batch-size 25] [--steps '<json>' | @file]
//
// With no --steps the worker runs its default loop: claim -> submit everything
// -> release, until the queue reports NO_WORK. For scripted scenarios a JSON
// list of steps can be supplied:
//   {"claim": {}}                 claim one portion (optional leaseMs/jobId;
//                                 jobIdFile reads the id at run time,
//                                 continueOnNoWork keeps going on NO_WORK)
//   {"submitN": 10}               submit the next N unconfirmed tiles
//   {"submitAll": true}           submit every unconfirmed tile in the portion
//   {"expectStatus": 403}         (on submitN/staleSubmit) require this HTTP status
//   {"sleep": 1000}               pause (simulates a slow/stuck renderer)
//   {"waitFile": "/tmp/go"}       pause until the file appears
//   {"requery": true}             refresh current coverage/validity from the service
//   {"staleSubmit": 3}            submit N tiles with the *previous* token
//   {"release": true}             hand the portion back as available
//   {"loop": true}                claim/submit/release until NO_WORK

import { existsSync, readFileSync } from 'node:fs';
import { readFile } from 'node:fs/promises';
import { randomUUID } from 'node:crypto';
import { loadFixture, expectedValue, fixtureVersion, type Fixture } from './fixture.ts';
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
  todo: Range[];
  /** fixture generation this portion's job is pinned to */
  fixtureVersion: string;
}

/**
 * Registry of fixture generations known to this worker. The local fixture
 * passed via --fixture seeds it; further generations are fetched from the
 * service on demand. A generation is downloaded at most once and reused for
 * every later claim that needs the same version, so copies never grow with
 * the number of jobs.
 */
class FixtureRegistry {
  private readonly fixtures = new Map<string, Fixture>();
  readonly downloads: string[] = [];

  constructor(localFixture: Fixture) {
    this.fixtures.set(fixtureVersion(localFixture), localFixture);
  }

  get size(): number {
    return this.fixtures.size;
  }

  has(version: string): boolean {
    return this.fixtures.has(version);
  }

  get(version: string): Fixture {
    const fx = this.fixtures.get(version);
    if (!fx) throw new Error(`fixture generation ${version} not loaded`);
    return fx;
  }

  /** Ensure the generation is available locally, fetching it once if needed. */
  async ensure(version: string): Promise<Fixture> {
    const existing = this.fixtures.get(version);
    if (existing) return existing;
    const res = await fetch(`${SERVER}/fixtures/${encodeURIComponent(version)}`);
    if (!res.ok) throw new Error(`fixture ${version} unavailable from service: HTTP ${res.status}`);
    const body = (await res.json()) as Fixture & { version?: string };
    const fx: Fixture = { seed: body.seed, overrides: body.overrides ?? {}, version: body.version ?? version };
    if (fixtureVersion(fx) !== version) {
      throw new Error(`service returned fixture whose content does not match version ${version}`);
    }
    this.fixtures.set(version, fx);
    this.downloads.push(version);
    return fx;
  }
}

class Worker {
  readonly fixtures: FixtureRegistry;
  /**
   * Locally computed results, reusable across re-claims. Keyed by
   * fixture version *and* tile, so the same tile number under two fixture
   * generations keeps two isolated values.
   */
  readonly cache = new Map<string, string>();
  lease: Lease | null = null;
  prevToken: string | null = null;
  /** per-process run id + monotonic sequence => unique, retry-safe batch ids */
  readonly runId = randomUUID().slice(0, 8);
  batchSeq = 0;

  constructor(localFixture: Fixture) {
    this.fixtures = new FixtureRegistry(localFixture);
  }

  valueFor(tile: number): string {
    const l = this.lease;
    if (!l) throw new Error('no active claim');
    const key = `${l.fixtureVersion}:${tile}`;
    let v = this.cache.get(key);
    if (v === undefined) {
      v = expectedValue(this.fixtures.get(l.fixtureVersion), tile);
      this.cache.set(key, v);
    }
    return v;
  }

  /** how many cached values belong to one fixture generation */
  cacheSize(version: string): number {
    const prefix = `${version}:`;
    let n = 0;
    for (const key of this.cache.keys()) if (key.startsWith(prefix)) n++;
    return n;
  }

  /** fixture versions this process had to download (vs reuse from local/registry) */
  get downloads(): string[] {
    return this.fixtures.downloads;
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
    const fxVersion: string = body.fixtureVersion;
    const fetched = !this.fixtures.has(fxVersion);
    await this.fixtures.ensure(fxVersion); // download this generation once, reuse afterwards
    if (this.lease) this.prevToken = this.lease.token;
    this.lease = {
      segmentId: body.segment.id,
      token: body.token,
      start: body.segment.start,
      end: body.segment.end,
      todo: body.todoRanges,
      fixtureVersion: fxVersion,
    };
    const todoCount = body.todoRanges.reduce((n: number, [a, b]: Range) => n + (b - a + 1), 0);
    log(
      `${body.takeover ? 'took over' : 'claimed'} seg ${body.segment.id.slice(0, 8)} ` +
      `[${body.segment.start}, ${body.segment.end}] epoch=${body.segment.epoch} todo=${todoCount} ` +
      `fixture=${fxVersion.slice(0, 8)}${fetched ? ' (downloaded)' : ' (reused)'}`,
    );
    return true;
  }

  /** pull up to n tiles off the current todo list */
  private take(n: number): number[] {
    const out: number[] = [];
    const l = this.lease;
    if (!l) return out;
    while (out.length < n && l.todo.length > 0) {
      const [a, b] = l.todo[0];
      out.push(a);
      if (a === b) l.todo.shift();
      else l.todo[0] = [a + 1, b];
    }
    return out;
  }

  private todoCount(): number {
    if (!this.lease) return 0;
    return this.lease.todo.reduce((n, [a, b]) => n + (b - a + 1), 0);
  }

  async submitTiles(tiles: number[], opts: { token?: string; expectStatus?: number } = {}): Promise<void> {
    const l = this.lease;
    if (!l) throw new Error('no active claim');
    for (let i = 0; i < tiles.length; i += BATCH_SIZE) {
      const chunk = tiles.slice(i, i + BATCH_SIZE);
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
      const cached = chunk.filter((t) => this.cache.has(`${l.fixtureVersion}:${t}`)).length;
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
    log(`precomputed ${count} tiles (cache=${this.cacheSize(l.fixtureVersion)} for ${l.fixtureVersion.slice(0, 8)}, generations=${this.fixtures.size})`);
  }

  async submitN(n: number, opts: { expectStatus?: number } = {}): Promise<void> {
    const tiles = this.take(n);
    if (tiles.length === 0) {
      log('nothing left to submit in this portion');
      return;
    }
    await this.submitTiles(tiles, opts);
  }

  async submitAll(): Promise<void> {
    for (;;) {
      const tiles = this.take(BATCH_SIZE * 10);
      if (tiles.length === 0) break;
      await this.submitTiles(tiles);
    }
  }

  async requery(): Promise<void> {
    const l = this.lease;
    if (!l) throw new Error('no active claim');
    const { status, body } = await apiWithRetry('GET', `/segments/${l.segmentId}?token=${l.token}`);
    if (status !== 200) throw new Error(`requery failed: ${status} ${JSON.stringify(body)}`);
    l.start = body.start;
    l.end = body.end;
    l.todo = body.todoRanges;
    if (typeof body.fixtureVersion === 'string') l.fixtureVersion = body.fixtureVersion;
    log(
      `requery seg ${l.segmentId.slice(0, 8)} -> [${body.start}, ${body.end}] state=${body.state} ` +
      `tokenValid=${body.tokenValid} leaseValid=${body.leaseValid} fixture=${l.fixtureVersion.slice(0, 8)} ` +
      `todo=${body.todoRanges.reduce((n: number, [a, b]: Range) => n + (b - a + 1), 0)}`,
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
      if (this.todoCount() === 0) {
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
      const opts = typeof step.claim === 'object' ? { ...step.claim } : {};
      // A job id that only becomes known after the worker started (e.g. a job
      // created while the worker waits across a service restart) can be read
      // from a file when the step actually runs.
      if (typeof opts.jobIdFile === 'string') {
        opts.jobId = readFileSync(opts.jobIdFile, 'utf8').trim();
        delete opts.jobIdFile;
      }
      const ok = await worker.claim(opts);
      if (!ok && !step.continueOnNoWork) return;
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
  const localFixture = loadFixture(FIXTURE_PATH);
  const worker = new Worker(localFixture);
  await runSteps(worker, steps);
  const perVersion = [...new Set(
    [...worker.cache.keys()].map((k) => k.split(':')[0]),
  )].map((v) => `${v.slice(0, 8)}=${worker.cacheSize(v)}`).join(' ');
  log(
    `done  fixtureGenerations=${worker.fixtures.size} downloads=${worker.downloads.length} ` +
    `downloaded=[${worker.downloads.map((v) => v.slice(0, 8)).join(',')}] cachePerVersion={${perVersion}}`,
  );
}

main().then(
  () => process.exit(0),
  (e) => {
    log(`FAILED: ${e instanceof Error ? e.message : String(e)}`);
    process.exit(1);
  },
);
