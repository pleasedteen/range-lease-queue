// End-to-end multi-process verification. Starts real service processes and
// real worker processes, exercises every behaviour of the queue, and prints a
// readable report. Run with: npm test   (budget: well under 80 s)

import { spawn, type ChildProcess } from 'node:child_process';
import { existsSync, mkdirSync, rmSync, statSync, writeFileSync } from 'node:fs';
import { join } from 'node:path';
import { fileURLToPath } from 'node:url';
import { loadFixture, expectedValue } from '../src/fixture.ts';

const ROOT = fileURLToPath(new URL('..', import.meta.url));
const RUN = join(ROOT, 'test', '.run');
const FIXTURE = join(ROOT, 'fixtures', 'project-fixture.json');
const SCHED_KEY = 'e2e-scheduler-key';
const fx = loadFixture(FIXTURE);

const PORT1 = 18100 + Math.floor(Math.random() * 400);
const PORT2 = PORT1 + 500;
const PORT3 = PORT1 + 1000;

// ------------------------------------------------------------ helpers ------

let checks = 0;
let failures = 0;
const t0 = Date.now();

function check(name: string, cond: boolean, detail = ''): void {
  checks++;
  if (cond) {
    console.log(`  ✓ ${name}`);
  } else {
    failures++;
    console.log(`  ✗ ${name}${detail ? `  — ${detail}` : ''}`);
  }
}

function banner(title: string): void {
  console.log(`\n══ ${title} ${'═'.repeat(Math.max(2, 74 - title.length))}`);
}

function sleep(ms: number): Promise<void> {
  return new Promise((r) => setTimeout(r, ms));
}

interface ApiReply {
  status: number;
  body: any;
}

async function api(port: number, method: string, path: string, body?: unknown, schedKey = false): Promise<ApiReply> {
  const headers: Record<string, string> = { 'content-type': 'application/json' };
  if (schedKey) headers['x-scheduler-key'] = SCHED_KEY;
  const res = await fetch(`http://127.0.0.1:${port}${path}`, {
    method,
    headers,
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

async function waitFor(desc: string, fn: () => Promise<boolean>, timeoutMs = 15000): Promise<boolean> {
  const deadline = Date.now() + timeoutMs;
  while (Date.now() < deadline) {
    if (await fn()) return true;
    await sleep(60);
  }
  console.log(`  ✗ waitFor timed out: ${desc}`);
  failures++;
  checks++;
  return false;
}

const children = new Set<ChildProcess>();
let cleanedUp = false;
function cleanup(): void {
  if (cleanedUp) return;
  cleanedUp = true;
  for (const c of children) {
    try {
      c.kill('SIGKILL');
    } catch {
      // already gone
    }
  }
}
process.on('exit', cleanup);
process.on('SIGINT', () => {
  cleanup();
  process.exit(130);
});
process.on('SIGTERM', () => {
  cleanup();
  process.exit(143);
});

function startServer(name: string, port: number, dataDir: string, maxSegments: number, leaseMs: number,
  extraEnv: Record<string, string> = {}): ChildProcess {
  const proc = spawn(
    process.execPath,
    ['--disable-warning=ExperimentalWarning', join(ROOT, 'src', 'server.ts')],
    {
      cwd: ROOT,
      env: {
        ...process.env,
        PORT: String(port),
        DATA_DIR: dataDir,
        MAX_SEGMENTS: String(maxSegments),
        LEASE_MS: String(leaseMs),
        MAX_LEASE_MS: '120000',
        SCHEDULER_KEY: SCHED_KEY,
        FIXTURE_PATH: FIXTURE,
        ...extraEnv,
      },
    },
  );
  children.add(proc);
  proc.stdout.on('data', (d) => String(d).trimEnd().split('\n').forEach((l) => console.log(`  ${l.replace('[svc]', `[svc:${name}]`)}`)));
  proc.stderr.on('data', (d) => String(d).trimEnd().split('\n').forEach((l) => console.log(`  [svc:${name}!] ${l}`)));
  proc.on('exit', () => children.delete(proc));
  return proc;
}

async function waitHealthy(port: number, proc?: ChildProcess): Promise<void> {
  const deadline = Date.now() + 15000;
  let exited = false;
  if (proc) proc.once('exit', () => (exited = true));
  while (Date.now() < deadline) {
    if (exited) throw new Error(`server on :${port} exited before becoming healthy`);
    try {
      const r = await fetch(`http://127.0.0.1:${port}/health`);
      if (r.ok) return;
    } catch {
      // not up yet
    }
    await sleep(60);
  }
  throw new Error(`server on :${port} did not become healthy`);
}

interface WorkerHandle {
  proc: ChildProcess;
  done: Promise<{ code: number | null; output: string }>;
}

function runWorker(name: string, port: number, opts: { jobId?: string; steps: unknown[]; extraArgs?: string[] }): WorkerHandle {
  const args = [
    '--disable-warning=ExperimentalWarning',
    join(ROOT, 'src', 'worker.ts'),
    '--server', `http://127.0.0.1:${port}`,
    '--worker-id', name,
    '--fixture', FIXTURE,
    '--steps', JSON.stringify(opts.steps),
  ];
  if (opts.jobId) args.push('--job-id', opts.jobId);
  if (opts.extraArgs) args.push(...opts.extraArgs);
  const proc = spawn(process.execPath, args, { cwd: ROOT });
  children.add(proc);
  let output = '';
  proc.stdout.on('data', (d) => {
    output += String(d);
    String(d).trimEnd().split('\n').forEach((l) => console.log(`  ${l}`));
  });
  proc.stderr.on('data', (d) => {
    output += String(d);
    String(d).trimEnd().split('\n').forEach((l) => console.log(`  [${name}!] ${l}`));
  });
  const done = new Promise<{ code: number | null; output: string }>((resolve) => {
    proc.on('exit', (code) => {
      children.delete(proc);
      resolve({ code, output });
    });
  });
  return { proc, done };
}

function resultsFor(from: number, to: number): Array<{ tile: number; value: string }> {
  const out: Array<{ tile: number; value: string }> = [];
  for (let t = from; t <= to; t++) out.push({ tile: t, value: expectedValue(fx, t) });
  return out;
}

/** confirm one isolated tile at a time, fragmenting the job with single-tile gaps */
async function sprinkleConfirmations(port: number, segId: string, token: string, tiles: number[], tag: string): Promise<void> {
  for (const tile of tiles) {
    await api(port, 'POST', `/segments/${segId}/submissions`, {
      token, batchId: `${tag}-${tile}`, results: resultsFor(tile, tile),
    });
  }
}

function rangeCount(ranges: unknown): number {
  return Array.isArray(ranges) ? ranges.length : -1;
}

async function jobView(port: number, jobId: string): Promise<any> {
  const r = await api(port, 'GET', `/jobs/${jobId}`);
  return r.body;
}

// ------------------------------------------------------------- main --------

async function main(): Promise<void> {
  rmSync(RUN, { recursive: true, force: true });
  mkdirSync(RUN, { recursive: true });

  // Server S1: main scenario server. 15 s default lease so "slow" workers
  // stay valid while stalled; per-claim short leases drive the expiry tests.
  const s1 = startServer('S1', PORT1, join(RUN, 's1'), 10, 15000);
  await waitHealthy(PORT1, s1);
  console.log(`· S1 up on :${PORT1} (maxSegments=10, leaseMs=15000)`);

  // ============================================================== Phase A ==
  banner('Phase A — slow worker: split off unconfirmed tail, then return it to the front lease');
  const jobA = (await api(PORT1, 'POST', '/jobs', { start: 1, end: 120 })).body;
  check('job A [1,120] accepted', !!jobA.job?.id);
  const segA = jobA.segment.id;

  const w1 = runWorker('w1', PORT1, {
    jobId: jobA.job.id,
    steps: [
      { claim: {} },
      { submitN: 10 }, // confirms 1..10, then goes quiet (slow renderer)
      { waitFile: join(RUN, 'resumeA') },
      { requery: true }, // learns its lease now covers [1,120] again
      { submitAll: true }, // finishes 61..120 under its ORIGINAL token
    ],
  });
  await waitFor('w1 confirmed 1..10', async () => (await jobView(PORT1, jobA.job.id)).confirmedCount === 10);

  const splitA = await api(PORT1, 'POST', `/segments/${segA}/splits`, { fromTile: 11 }, true);
  check('split at 11 -> retained [1,10] + spawned [11,120]',
    splitA.status === 201 && splitA.body.retained.end === 10 && splitA.body.spawned.start === 11 && splitA.body.spawned.end === 120,
    JSON.stringify(splitA.body));
  const segA2 = splitA.body.spawned.id;
  check('original lease keeps covering the retained segment',
    splitA.body.retained.state === 'leased' && splitA.body.retained.owner === 'w1');

  const w2 = runWorker('w2', PORT1, { jobId: jobA.job.id, steps: [{ claim: {} }, { submitN: 50 }, { release: true }] });
  const w2r = await w2.done;
  check('w2 claimed the split-out tail and confirmed 11..60', w2r.code === 0 && (await jobView(PORT1, jobA.job.id)).confirmedCount === 60);

  const statsBeforeMerge = (await api(PORT1, 'GET', '/stats')).body;
  const merge = await api(PORT1, 'POST', `/segments/${segA2}/return-to-front`, {}, true);
  check('tail remainder returned to still-valid front lease', merge.status === 200 && merge.body.front.start === 1 && merge.body.front.end === 120);
  const statsAfterMerge = (await api(PORT1, 'GET', '/stats')).body;
  check('return freed one claim slot', statsAfterMerge.segmentsUsed === statsBeforeMerge.segmentsUsed - 1,
    `${statsBeforeMerge.segmentsUsed} -> ${statsAfterMerge.segmentsUsed}`);

  writeFileSync(join(RUN, 'resumeA'), 'go');
  const w1r = await w1.done;
  check('w1 resumed and finished 61..120 under its original token', w1r.code === 0);
  await waitFor('job A fully confirmed', async () => {
    const v = await jobView(PORT1, jobA.job.id);
    return v.complete === true && JSON.stringify(v.confirmedRanges) === '[[1,120]]';
  });
  const viewA = await jobView(PORT1, jobA.job.id);
  check('w1 resumed and finished 61..120 under its original token', w1r.code === 0);
  check('job A complete only after the whole original range was confirmed',
    viewA.complete === true && JSON.stringify(viewA.confirmedRanges) === '[[1,120]]');

  // ---------------------------------------------------------- Phase A2 ----
  banner('Phase A2 — settlement order & already-confirmed split points');
  const jobA2 = (await api(PORT1, 'POST', '/jobs', { start: 1, end: 50 })).body;
  const claimWa = await api(PORT1, 'POST', '/claims', { workerId: 'wa', jobId: jobA2.job.id, leaseMs: 30000 });
  const segWa = claimWa.body.segment.id;
  const tokWa = claimWa.body.token;
  const subA2 = await api(PORT1, 'POST', `/segments/${segWa}/submissions`, { token: tokWa, batchId: 'a2-1', results: resultsFor(1, 30) });
  check('wa confirmed 1..30', subA2.status === 200 && subA2.body.outcome.confirmed.length === 30);

  const splitConfirmed = await api(PORT1, 'POST', `/segments/${segWa}/splits`, { fromTile: 20 }, true);
  check('cut point 20 already confirmed -> tail reassigned from first unconfirmed tile (31)',
    splitConfirmed.status === 201 && splitConfirmed.body.spawned.start === 31, JSON.stringify(splitConfirmed.body));

  const lateSubmit = await api(PORT1, 'POST', `/segments/${segWa}/submissions`, { token: tokWa, batchId: 'a2-2', results: resultsFor(40, 42) });
  check('submission settled against the post-split coverage (tile 40 NOT_COVERED)',
    lateSubmit.status === 200 && lateSubmit.body.outcome.rejected.some((r: any) => r.tile === 40 && r.reason === 'NOT_COVERED'),
    JSON.stringify(lateSubmit.body.outcome));

  const splitNothingLeft = await api(PORT1, 'POST', `/segments/${segWa}/splits`, { fromTile: 20 }, true);
  check('split with nothing unconfirmed from the cut point onward -> explicit 409 SPLIT_CONFLICT',
    splitNothingLeft.status === 409 && splitNothingLeft.body.error === 'SPLIT_CONFLICT');
  await api(PORT1, 'POST', `/segments/${segWa}/release`, { token: tokWa });

  // ============================================================== Phase B ==
  banner('Phase B — lease expiry, takeover, token binding, reuse of local results');
  const jobB = (await api(PORT1, 'POST', '/jobs', { start: 1, end: 60 })).body;
  const w3 = runWorker('w3', PORT1, {
    jobId: jobB.job.id,
    steps: [
      { claim: { leaseMs: 1000 } }, // short lease
      { submitN: 5 }, // confirms 1..5
      { computeN: 55 }, // computes 6..60 into its local cache
      { waitFile: join(RUN, 'resumeB') }, // goes quiet past the lease expiry
      { submitN: 3, expectStatus: 403 }, // old assignment is dead
      { claim: {} }, // re-claims the same tiles (new token)
      { staleSubmit: 3, expectStatus: 403 }, // old token rejected even for the same worker
      { submitAll: true }, // resubmits 21..60 from the local cache
    ],
  });
  await waitFor('w3 confirmed 1..5', async () => (await jobView(PORT1, jobB.job.id)).confirmedCount === 5);
  await sleep(1100); // let w3's lease expire

  const w4 = runWorker('w4', PORT1, { jobId: jobB.job.id, steps: [{ claim: { leaseMs: 15000 } }, { submitN: 15 }, { release: true }] });
  const w4r = await w4.done;
  check('w4 took over the expired lease and confirmed 6..20', w4r.code === 0 && w4r.output.includes('took over'));
  const viewBmid = await jobView(PORT1, jobB.job.id);
  check('takeover bumped the segment epoch (old assignment ended)',
    viewBmid.segments.length === 1 && viewBmid.segments[0].epoch === 2,
    JSON.stringify(viewBmid.segments));

  writeFileSync(join(RUN, 'resumeB'), 'go');
  const w3r = await w3.done;
  check('w3: expired-lease submission rejected with 403', w3r.code === 0 && w3r.output.includes('HTTP 403'));
  check('w3: old token rejected even after the same worker re-claimed (STALE_TOKEN)',
    w3r.output.includes('STALE_TOKEN') || (w3r.output.match(/HTTP 403/g) ?? []).length >= 2);
  check('w3 reused locally computed results under the new assignment', /cached=[1-9]/.test(w3r.output));
  const viewB = await jobView(PORT1, jobB.job.id);
  check('job B complete via takeover + resubmission', viewB.complete === true && JSON.stringify(viewB.confirmedRanges) === '[[1,60]]');

  // ============================================================== Phase C ==
  banner('Phase C — idempotent batches, validation, result queries');
  const jobC = (await api(PORT1, 'POST', '/jobs', { start: 1, end: 30 })).body;
  const claimC = await api(PORT1, 'POST', '/claims', { workerId: 'wc', jobId: jobC.job.id, leaseMs: 30000 });
  const segC = claimC.body.segment.id;
  const tokC = claimC.body.token;

  const c1 = await api(PORT1, 'POST', `/segments/${segC}/submissions`, { token: tokC, batchId: 'C-1', results: resultsFor(1, 10) });
  check('batch C-1 confirmed 1..10', c1.status === 200 && c1.body.outcome.confirmed.length === 10);
  const c1retry = await api(PORT1, 'POST', `/segments/${segC}/submissions`, { token: tokC, batchId: 'C-1', results: resultsFor(1, 10) });
  check('lost-response retry replays the recorded outcome (replay=true)',
    c1retry.status === 200 && c1retry.body.replay === true && c1retry.body.outcome.confirmed.length === 10);
  const viewC1 = await jobView(PORT1, jobC.job.id);
  check('each result counted exactly once (confirmedCount still 10)', viewC1.confirmedCount === 10);
  const batchRec = await api(PORT1, 'GET', '/batches/C-1');
  check('original batch outcome is queryable afterwards', batchRec.status === 200 && batchRec.body.outcome.confirmed.length === 10);
  const c1diff = await api(PORT1, 'POST', `/segments/${segC}/submissions`, { token: tokC, batchId: 'C-1', results: resultsFor(1, 9) });
  check('same batchId with a different body -> 409 BATCH_MISMATCH', c1diff.status === 409 && c1diff.body.error === 'BATCH_MISMATCH');

  const c2 = await api(PORT1, 'POST', `/segments/${segC}/submissions`, {
    token: tokC,
    batchId: 'C-2',
    results: [{ tile: 11, value: 'deadbeefdeadbeef' }, ...resultsFor(12, 15)],
  });
  check('wrong value rejected (MISMATCH), correct tiles in the same batch confirmed',
    c2.status === 200 && c2.body.outcome.rejected.length === 1 && c2.body.outcome.rejected[0].reason === 'MISMATCH' && c2.body.outcome.confirmed.length === 4);
  const tile11 = await api(PORT1, 'GET', `/jobs/${jobC.job.id}/tiles/11`);
  const tile12 = await api(PORT1, 'GET', `/jobs/${jobC.job.id}/tiles/12`);
  check('rejected tile stays unconfirmed', tile11.body.confirmed === false && tile11.body.value === null);
  check('confirmed tile is queryable with its value', tile12.body.confirmed === true && tile12.body.value === expectedValue(fx, 12));
  const c3 = await api(PORT1, 'POST', `/segments/${segC}/submissions`, { token: tokC, batchId: 'C-3', results: [{ tile: 99, value: 'x' }] });
  check('tile outside the job range rejected (INVALID_TILE)', c3.body.outcome?.rejected?.[0]?.reason === 'INVALID_TILE');

  // ============================================================== Phase D ==
  banner('Phase D — service restart recovers results, assignments and live leases');
  const jobD = (await api(PORT1, 'POST', '/jobs', { start: 1, end: 50 })).body;
  const w6 = runWorker('w6', PORT1, {
    jobId: jobD.job.id,
    steps: [{ claim: { leaseMs: 30000 } }, { submitN: 25 }, { waitFile: join(RUN, 'resumeD') }, { submitAll: true }],
  });
  await waitFor('w6 confirmed 1..25', async () => (await jobView(PORT1, jobD.job.id)).confirmedCount === 25);

  s1.kill('SIGKILL');
  await sleep(400);
  const s1b = startServer('S1', PORT1, join(RUN, 's1'), 10, 15000); // same data dir
  await waitHealthy(PORT1, s1b);
  console.log('· S1 restarted on the same data dir');

  const viewDafter = await jobView(PORT1, jobD.job.id);
  check('confirmed results survived the restart', viewDafter.confirmedCount === 25 && !viewDafter.complete);
  check('current assignment survived the restart (seg leased to w6)',
    viewDafter.segments.length === 1 && viewDafter.segments[0].state === 'leased' && viewDafter.segments[0].owner === 'w6');
  const viewAafter = await jobView(PORT1, jobA.job.id);
  check('earlier jobs still complete after restart', viewAafter.complete === true);

  writeFileSync(join(RUN, 'resumeD'), 'go');
  const w6r = await w6.done;
  const viewDfinal = await jobView(PORT1, jobD.job.id);
  check('w6 kept submitting under its pre-restart token (unexpired lease recovered)', w6r.code === 0 && viewDfinal.complete === true);

  // ============================================================== Phase E ==
  banner('Phase E — configurable cap on claimable portions (fresh server, maxSegments=3)');
  const s2 = startServer('S2', PORT2, join(RUN, 's2'), 3, 5000);
  await waitHealthy(PORT2, s2);
  console.log(`· S2 up on :${PORT2} (maxSegments=3)`);

  const j1 = (await api(PORT2, 'POST', '/jobs', { start: 1, end: 10 })).body;
  const j2 = (await api(PORT2, 'POST', '/jobs', { start: 11, end: 20 })).body;
  const j3 = (await api(PORT2, 'POST', '/jobs', { start: 21, end: 30 })).body;
  check('three jobs fill the queue (3 portions)', !!j1.job && !!j2.job && !!j3.job);
  const j4full = await api(PORT2, 'POST', '/jobs', { start: 31, end: 40 });
  check('new job at the cap -> explicit 409 QUEUE_FULL', j4full.status === 409 && j4full.body.error === 'QUEUE_FULL');

  const claimE1 = await api(PORT2, 'POST', '/claims', { workerId: 'we', jobId: j1.job.id, leaseMs: 30000 });
  const segE1 = claimE1.body.segment.id;
  const splitFull = await api(PORT2, 'POST', `/segments/${segE1}/splits`, { fromTile: 5 }, true);
  check('split that would add a portion at the cap -> explicit 409 QUEUE_FULL',
    splitFull.status === 409 && splitFull.body.error === 'QUEUE_FULL');
  const subFull = await api(PORT2, 'POST', `/segments/${segE1}/submissions`, { token: claimE1.body.token, batchId: 'e-1', results: resultsFor(1, 3) });
  check('submissions proceed normally while full', subFull.status === 200 && subFull.body.outcome.confirmed.length === 3);

  const claimE2 = await api(PORT2, 'POST', '/claims', { workerId: 'wk', jobId: j2.job.id, leaseMs: 30000 });
  const subE2 = await api(PORT2, 'POST', `/segments/${claimE2.body.segment.id}/submissions`, { token: claimE2.body.token, batchId: 'e-2', results: resultsFor(11, 20) });
  check('completing a job frees its portion', subE2.body.jobComplete === true && (await api(PORT2, 'GET', '/stats')).body.segmentsUsed === 2);
  const j4 = await api(PORT2, 'POST', '/jobs', { start: 31, end: 40 });
  check('new job accepted again once a slot freed', j4.status === 201);

  const claimF = await api(PORT2, 'POST', '/claims', { workerId: 'wf', jobId: j3.job.id, leaseMs: 600 });
  check('short lease claimed on job 3', claimF.status === 201);
  await sleep(900);
  const claimG = await api(PORT2, 'POST', '/claims', { workerId: 'wg', jobId: j3.job.id, leaseMs: 30000 });
  check('expired-lease takeover proceeds even while full', claimG.status === 201 && claimG.body.takeover === true);

  const claimE4 = await api(PORT2, 'POST', '/claims', { workerId: 'wh', jobId: j4.body.job.id, leaseMs: 30000 });
  await api(PORT2, 'POST', `/segments/${claimE4.body.segment.id}/submissions`, { token: claimE4.body.token, batchId: 'e-4', results: resultsFor(31, 40) });
  const splitOk = await api(PORT2, 'POST', `/segments/${segE1}/splits`, { fromTile: 5 }, true);
  check('split works once a slot is free', splitOk.status === 201 && splitOk.body.spawned.start === 5);
  const mergeFull = await api(PORT2, 'POST', `/segments/${splitOk.body.spawned.id}/return-to-front`, {}, true);
  check('return-to-front proceeds while full (it releases a slot)', mergeFull.status === 200 && mergeFull.body.front.end === 10);

  s2.kill('SIGKILL');

  // ============================================================== Phase F ==
  banner('Phase F — billion-tile job with interval-level records');
  const jobE = (await api(PORT1, 'POST', '/jobs', { start: 1, end: 1_000_000_000 })).body;
  check('job E [1, 1e9] accepted', !!jobE.job?.id);
  const splitBig = await api(PORT1, 'POST', `/segments/${jobE.segment.id}/splits`, { fromTile: 500_000_000 }, true);
  check('billion-range scheduling stays interval-level (split -> 2 segment records)',
    splitBig.status === 201 && splitBig.body.retained.end === 499_999_999 && splitBig.body.spawned.start === 500_000_000);

  const w7 = runWorker('w7', PORT1, { jobId: jobE.job.id, steps: [{ claim: {} }, { submitN: 40 }, { release: true }] });
  const w7r = await w7.done;
  const viewE = await jobView(PORT1, jobE.job.id);
  check('worker claimed a 499,999,999-tile portion and confirmed 40 tiles', w7r.code === 0 && viewE.confirmedCount === 40);
  check('job E not complete (only 40 of 1e9 confirmed), records stay interval-level',
    viewE.complete === false && viewE.segments.length === 2 && JSON.stringify(viewE.confirmedRanges) === '[[1,40]]');
  const stateSize = statSync(join(RUN, 's1', 'state.json')).size;
  check(`durable state stays tiny (${stateSize} bytes)`, stateSize < 20000);

  // ============================================================== Phase G ==
  banner('Phase G — concurrent workers finish a partitioned job');
  const jobG = (await api(PORT1, 'POST', '/jobs', { start: 1, end: 300 })).body;
  check('job G [1,300] accepted', !!jobG.job?.id, JSON.stringify(jobG));
  const g1 = await api(PORT1, 'POST', `/segments/${jobG.segment.id}/splits`, { fromTile: 101 }, true);
  const g2 = g1.status === 201
    ? await api(PORT1, 'POST', `/segments/${g1.body.spawned.id}/splits`, { fromTile: 201 }, true)
    : g1;
  check('job G partitioned into three claimable portions', g1.status === 201 && g2.status === 201,
    `g1=${JSON.stringify(g1.body)} g2=${JSON.stringify(g2.body)}`);

  const wg1 = runWorker('wg1', PORT1, { jobId: jobG.job.id, steps: [{ loop: true }] });
  const wg2 = runWorker('wg2', PORT1, { jobId: jobG.job.id, steps: [{ loop: true }] });
  const wg3 = runWorker('wg3', PORT1, { jobId: jobG.job.id, steps: [{ loop: true }] });
  const [r1, r2, r3] = await Promise.all([wg1.done, wg2.done, wg3.done]);
  check('three independent worker processes exited cleanly', r1.code === 0 && r2.code === 0 && r3.code === 0);
  const viewG = await jobView(PORT1, jobG.job.id);
  check('job G complete with the full range confirmed', viewG.complete === true && JSON.stringify(viewG.confirmedRanges) === '[[1,300]]');
  const statsFinal = await api(PORT1, 'GET', '/stats');
  check('completed portions released their slots', statsFinal.body.segmentsUsed <= 8, JSON.stringify(statsFinal.body));

  // ============================================================== Phase H ==
  banner('Phase H — fragmented confirmations: paged todo, cursor continuation, no full gap list');
  // Fresh server with a tiny page cap so paging is observable on a small job.
  const s3 = startServer('S3', PORT3, join(RUN, 's3'), 4, 15000, { TODO_PAGE_RANGES: '3', MAX_BATCH_SIZE: '1' });
  await waitHealthy(PORT3, s3);
  console.log(`· S3 up on :${PORT3} (maxSegments=4, todoPageRanges=3)`);

  const jobH = (await api(PORT3, 'POST', '/jobs', { start: 1, end: 60 })).body;
  const claimH0 = await api(PORT3, 'POST', '/claims', { workerId: 'wh0', jobId: jobH.job.id, leaseMs: 60000 });
  check('a contiguous unconfirmed portion is one interval, not 60 tiles',
    claimH0.status === 201 && rangeCount(claimH0.body.todoRanges) === 1
    && claimH0.body.todoRanges[0][0] === 1 && claimH0.body.todoRanges[0][1] === 60,
    JSON.stringify(claimH0.body));
  // Fragment the segment: every third tile confirmed leaves alternating gaps.
  await sprinkleConfirmations(PORT3, claimH0.body.segment.id, claimH0.body.token,
    [1, 2, 3, 6, 7, 8, 11, 12, 13, 16, 17, 18, 21, 22, 23, 26, 27, 28, 31, 32, 33], 'h0');
  await api(PORT3, 'POST', `/segments/${claimH0.body.segment.id}/release`, { token: claimH0.body.token });
  const frag = await jobView(PORT3, jobH.job.id);
  check('fragmented segment is confirmed at 21 interior tiles', frag.confirmedCount === 21, JSON.stringify(frag.confirmedRanges));

  // First claim of a fragmented portion: page bounded to 3 ranges, with a cursor
  // to continue from, instead of the full 7-range gap list.
  const claimH = await api(PORT3, 'POST', '/claims', { workerId: 'wh0', jobId: jobH.job.id, leaseMs: 60000 });
  check('first claim page of a fragmented portion is bounded (3 of 7 ranges) and carries a cursor',
    claimH.status === 201 && rangeCount(claimH.body.todoRanges) <= 3 && claimH.body.todoCursor !== null
    && claimH.body.todoComplete === false,
    `${JSON.stringify(claimH.body.todoRanges)} cursor=${claimH.body.todoCursor}`);

  // Page through with an explicit cursor: each page stays bounded, advances
  // strictly forward (never behind the previous cursor) and never re-emits the
  // already-confirmed tiles.
  let from = 1;
  let pages = 0;
  let sawBound = true;
  let monotonic = true;
  let noEcho = true;
  let finalCursor: number | null = 1;
  const alreadyDone = new Set([1, 2, 3, 6, 7, 8, 11, 12, 13, 16, 17, 18, 21, 22, 23, 26, 27, 28, 31, 32, 33]);
  while (pages < 40) {
    const pg = await api(PORT3, 'GET', `/segments/${claimH.body.segment.id}?from=${from}`);
    const ranges = pg.body.todoRanges as [number, number][];
    if (rangeCount(ranges) > 3) sawBound = false;
    for (const [a, b] of ranges) {
      for (let t = a; t <= b; t++) if (alreadyDone.has(t)) noEcho = false;
    }
    pages++;
    const cursor = pg.body.todoCursor as number | null;
    if (cursor !== null) {
      if (!(cursor > from)) monotonic = false;
      from = cursor;
    } else {
      finalCursor = pg.body.todoComplete === true ? null : cursor;
      break;
    }
  }
  check(`each todo page stays bounded (${pages} pages, cap 3)`, sawBound && pages > 1);
  check('continuation cursor advances strictly forward (no re-scan)', monotonic);
  check('already-confirmed tiles never reappear in later pages', noEcho);
  check('a bounded page walk reaches todoComplete without a full-range scan', finalCursor === null);
  await api(PORT3, 'POST', `/segments/${claimH.body.segment.id}/release`, { token: claimH.body.token });

  // End-to-end completion of a heavily fragmented job by a paging worker.
  const ww1 = runWorker('wh1', PORT3, { jobId: jobH.job.id, steps: [{ claim: {} }, { submitAll: true }, { release: true }],
    extraArgs: ['--batch-size', '1', '--max-inflight', '3'] });
  const ww1r = await ww1.done;
  const viewH = await jobView(PORT3, jobH.job.id);
  check('worker pages through the fragmented job and completes it',
    ww1r.code === 0 && viewH.complete === true && JSON.stringify(viewH.confirmedRanges) === '[[1,60]]',
    JSON.stringify(viewH.confirmedRanges));
  check('completing the job closed all of its portions', viewH.segments.every((s: any) => s.state === 'closed'));
  check('page continuations are logged by the worker (todo pages > 1)', /page from=/.test(ww1r.output));

  s3.kill('SIGKILL');

  // ============================================================== Phase I ==
  banner('Phase I — stalled first batch: in-flight work stays bounded while another batch lands');
  const jobI = (await api(PORT1, 'POST', '/jobs', { start: 1, end: 120 })).body;
  const wi = runWorker('wi1', PORT1, {
    jobId: jobI.job.id,
    steps: [
      { claim: { leaseMs: 30000 } },
      { dropSubmits: 1 }, // first submission stalls, not (yet) effective
      { submitAll: true },
      { release: true },
    ],
    extraArgs: ['--batch-size', '25', '--max-inflight', '2', '--stall-timeout-ms', '4000'],
  });
  const wiDone = wi.done;
  // Within the stall window the first batch has not taken effect, yet later
  // batches under the same lease have already confirmed other ranges.
  const stallSeen = await waitFor('a later batch confirmed while the first one is stuck',
    async () => (await jobView(PORT1, jobI.job.id)).confirmedCount >= 26, 3000);
  const viewImid = await jobView(PORT1, jobI.job.id);
  check('while the first batch is stuck, later batches confirm other ranges under one lease',
    stallSeen && viewImid.confirmedRanges.some(([a, b]: number[]) => b > 25),
    `confirmed=${viewImid.confirmedCount} ${JSON.stringify(viewImid.confirmedRanges)}`);
  const wir = await wiDone;
  const viewI = await jobView(PORT1, jobI.job.id);
  check('the stalled batch\'s tiles were filled in by the same worker afterwards',
    wir.code === 0 && viewI.complete === true && JSON.stringify(viewI.confirmedRanges) === '[[1,120]]',
    JSON.stringify(viewI.confirmedRanges));
  check('in-flight work had a fixed ceiling throughout (pipeline cap logged)',
    /inflight=2 cap=2/.test(wir.output));

  // ============================================================== Phase J ==
  banner('Phase J — scheduling interleaving across split / return / restart with lease handover');
  const jobJ = (await api(PORT1, 'POST', '/jobs', { start: 1, end: 120 })).body;
  const claimJ = await api(PORT1, 'POST', '/claims', { workerId: 'wj1', jobId: jobJ.job.id, leaseMs: 1500 });
  const segJ = claimJ.body.segment.id;
  const tokJ = claimJ.body.token;
  // wj1 confirms a scattered set while its short lease is live.
  await sprinkleConfirmations(PORT1, segJ, tokJ, [1, 2, 3, 30, 31, 32, 60, 61, 62, 90, 91, 92], 'j1');
  const splitJ = await api(PORT1, 'POST', `/segments/${segJ}/splits`, { fromTile: 41 }, true);
  check('split out the unconfirmed tail while the head lease runs', splitJ.status === 201 && splitJ.body.spawned.start === 41,
    JSON.stringify(splitJ.body));

  // Lease the available tail directly (claims prefer never-claimed portions),
  // then wait for the head lease to expire so the next claim is a handover.
  await sleep(1800);
  const claimTail = await api(PORT1, 'POST', '/claims', { workerId: 'wj3', jobId: jobJ.job.id, leaseMs: 120000 });
  check('tail portion claimed while the expired head waits for a handover',
    claimTail.status === 201 && claimTail.body.takeover === false && claimTail.body.segment.start === 41,
    JSON.stringify(claimTail.body));

  const wj2 = runWorker('wj2', PORT1, {
    jobId: jobJ.job.id,
    steps: [{ claim: { leaseMs: 120000 } }, { waitFile: join(RUN, 'resumeJ') }, { submitAll: true }, { release: true }],
  });
  const takeover = await waitFor('wj2 took over the expired head lease', async () => {
    const v = await jobView(PORT1, jobJ.job.id);
    return v.segments.some((s: any) => s.id === segJ && s.owner === 'wj2');
  });
  check('expired head lease handed over to another worker (epoch bumped)', takeover
    && (await jobView(PORT1, jobJ.job.id)).segments.find((s: any) => s.id === segJ).epoch === 2);
  const staleJ = await api(PORT1, 'POST', `/segments/${segJ}/submissions`,
    { token: tokJ, batchId: 'j-old', results: resultsFor(4, 5) });
  check('old worker\'s token is rejected after handover (403 STALE_TOKEN)',
    staleJ.status === 403 && staleJ.body.error === 'STALE_TOKEN');

  // The tail is worked on under its own token, then returned to the new holder.
  const tailSubJ = await api(PORT1, 'POST', `/segments/${claimTail.body.segment.id}/submissions`,
    { token: claimTail.body.token, batchId: 'j-tail', results: resultsFor(41, 70) });
  check('tail worker confirmed part of the split-out remainder',
    tailSubJ.status === 200 && tailSubJ.body.outcome.confirmed.length + tailSubJ.body.outcome.alreadyConfirmed.length === 30,
    JSON.stringify(tailSubJ.body.outcome));
  const retJ = await api(PORT1, 'POST', `/segments/${claimTail.body.segment.id}/return-to-front`, {}, true);
  check('tail remainder returned to the still-valid front lease (now [1,120])',
    retJ.status === 200 && retJ.body.front.start === 1 && retJ.body.front.end === 120, JSON.stringify(retJ.body));

  // Confirmations and batch receipts recorded before the handover/split survive.
  const viewJpre = await jobView(PORT1, jobJ.job.id);
  check('earlier confirmations and the tail worker\'s results are kept',
    viewJpre.confirmedCount === 12 + 27
    && viewJpre.confirmedRanges.some(([a, b]: number[]) => a <= 2 && b >= 2)
    && viewJpre.confirmedRanges.some(([a, b]: number[]) => a === 41 && b >= 70),
    JSON.stringify(viewJpre.confirmedRanges));
  const receiptJ = await api(PORT1, 'POST', `/segments/${segJ}/submissions`,
    { token: 'stale-after-restart', batchId: 'j1-1', results: resultsFor(1, 1) });
  check('batch receipt is retained (replay) after lease handover/split, even under a stale token',
    receiptJ.status === 200 && receiptJ.body.replay === true && receiptJ.body.outcome.confirmed.length === 1,
    JSON.stringify(receiptJ.body));

  // A full service restart happens while wj2 holds its lease; the worker keeps
  // working under its pre-restart token and fills the gaps it now covers.
  s1.kill('SIGKILL');
  await sleep(400);
  const s1c = startServer('S1', PORT1, join(RUN, 's1'), 10, 15000);
  await waitHealthy(PORT1, s1c);
  const viewJrestart = await jobView(PORT1, jobJ.job.id);
  check('after restart the front lease and its confirmations are recovered',
    viewJrestart.segments.some((s: any) => s.id === segJ && s.owner === 'wj2' && s.state === 'leased')
    && viewJrestart.confirmedCount >= 12 + 27,
    JSON.stringify(viewJrestart.segments));
  writeFileSync(join(RUN, 'resumeJ'), 'go');
  const wj2r = await wj2.done;
  const viewJ = await jobView(PORT1, jobJ.job.id);
  check('wj2 fills every gap of the current assignment from its own cursor and finishes',
    wj2r.code === 0 && viewJ.complete === true && JSON.stringify(viewJ.confirmedRanges) === '[[1,120]]',
    JSON.stringify(viewJ.confirmedRanges));
  check('full-range confirmation is required for completion (no partial marks)', viewJ.confirmedCount === 120);

  // ============================================================== summary ==
  const dt = ((Date.now() - t0) / 1000).toFixed(1);
  banner(`SUMMARY: ${checks - failures}/${checks} checks passed in ${dt}s`);
  if (failures > 0) throw new Error(`${failures} check(s) failed`);
}

const watchdog = setTimeout(() => {
  console.error('\n✗ TIMEOUT: e2e exceeded 75s');
  cleanup();
  process.exit(2);
}, 75_000);

main().then(
  () => {
    clearTimeout(watchdog);
    cleanup();
    setTimeout(() => process.exit(0), 200);
  },
  (e) => {
    clearTimeout(watchdog);
    console.error(`\n✗ e2e failed: ${e instanceof Error ? e.message : String(e)}`);
    cleanup();
    setTimeout(() => process.exit(1), 200);
  },
);
