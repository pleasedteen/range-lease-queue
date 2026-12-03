// End-to-end multi-process verification. Starts real service processes and
// real worker processes, exercises every behaviour of the queue, and prints a
// readable report. Run with: npm test   (budget: well under 80 s)

import { spawn, type ChildProcess } from 'node:child_process';
import { existsSync, mkdirSync, readdirSync, rmSync, statSync, writeFileSync } from 'node:fs';
import { join } from 'node:path';
import { fileURLToPath } from 'node:url';
import { loadFixture, expectedValue, fixtureVersion } from '../src/fixture.ts';

const ROOT = fileURLToPath(new URL('..', import.meta.url));
const RUN = join(ROOT, 'test', '.run');
const FIXTURE = join(ROOT, 'fixtures', 'project-fixture.json');
const FIXTURE_V2 = join(ROOT, 'fixtures', 'project-fixture-v2.json');
const SCHED_KEY = 'e2e-scheduler-key';
const fx = loadFixture(FIXTURE);
const fxV2 = loadFixture(FIXTURE_V2);
const V1 = fixtureVersion(fx);
const V2 = fixtureVersion(fxV2);

const PORT1 = 18100 + Math.floor(Math.random() * 400);
const PORT2 = PORT1 + 500;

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

function startServer(name: string, port: number, dataDir: string, maxSegments: number, leaseMs: number, fixturePath = FIXTURE): ChildProcess {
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
        FIXTURE_PATH: fixturePath,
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

function runWorker(name: string, port: number, opts: { jobId?: string; steps: unknown[]; fixture?: string; stepsFile?: string }): WorkerHandle {
  const args = [
    '--disable-warning=ExperimentalWarning',
    join(ROOT, 'src', 'worker.ts'),
    '--server', `http://127.0.0.1:${port}`,
    '--worker-id', name,
    '--fixture', opts.fixture ?? FIXTURE,
  ];
  if (opts.stepsFile) {
    writeFileSync(opts.stepsFile, JSON.stringify(opts.steps));
    args.push('--steps', `@${opts.stepsFile}`);
  } else {
    args.push('--steps', JSON.stringify(opts.steps));
  }
  if (opts.jobId) args.push('--job-id', opts.jobId);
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
  const s1 = startServer('S1', PORT1, join(RUN, 's1'), 12, 15000);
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
  const s1b = startServer('S1', PORT1, join(RUN, 's1'), 12, 15000); // same data dir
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
  banner('Phase H — fixture generations: restart with a new fixture, one worker mixes both');

  // First finish the small leftovers of earlier V1 jobs so segment slots stay
  // well under the cap. The billion-tile job's portions are intentionally left
  // open; all Phase H claims are job-scoped so no worker ever touches them.
  const sweep = runWorker('wsweep', PORT1, {
    steps: [
      { claim: { jobId: jobA2.job.id } }, { submitAll: true }, { release: true },
      { claim: { jobId: jobC.job.id } }, { submitAll: true }, { release: true },
    ],
  });
  const sweepDone = await sweep.done;
  check('pre-swap leftovers cleared under V1', sweepDone.code === 0);

  // S1 still runs the original fixture (V1). Create two V1 jobs: one kept
  // leased across the restart, one split so the tail needs a post-restart claim.
  const cur1 = await api(PORT1, 'GET', '/fixtures/current');
  check('service reports the current fixture generation', cur1.status === 200 && cur1.body.version === V1, JSON.stringify(cur1.body));

  const jobH1 = (await api(PORT1, 'POST', '/jobs', { start: 1, end: 80 })).body;
  const jobH2 = (await api(PORT1, 'POST', '/jobs', { start: 1, end: 60 })).body;
  const jobH4 = (await api(PORT1, 'POST', '/jobs', { start: 1, end: 25 })).body;
  check('V1 jobs are stamped with the V1 fixture version',
    jobH1.job.fixtureVersion === V1 && jobH2.job.fixtureVersion === V1 && jobH4.job.fixtureVersion === V1,
    JSON.stringify(jobH1.job));
  const splitH = await api(PORT1, 'POST', `/segments/${jobH2.segment.id}/splits`, { fromTile: 31 }, true);
  check('V1 job split into two portions', splitH.status === 201 && splitH.body.spawned.start === 31);
  const segH2tail = splitH.body.spawned.id;

  // The SAME default worker that ran earlier phases: holds a V1 lease open
  // across the restart (unexpired), then works a V2 job in the same process.
  // The V2 job does not exist yet when this worker starts, so its post-restart
  // claim reads the job id from a file at run time.
  const jobH3IdFile = join(RUN, 'jobH3.id');
  const wmix = runWorker('wmix', PORT1, {
    jobId: jobH1.job.id,
    steps: [
      { claim: { leaseMs: 60000 } },
      { submitN: 20 }, // confirms 1..20 of jobH1 under V1 before the restart
      { waitFile: join(RUN, 'resumeH') },
      { submitAll: true }, // pre-restart token must still work after the restart
      { release: true },
      { claim: { jobIdFile: jobH3IdFile } }, // V2 job id read when this step runs
      { submitAll: true },
      { release: true },
    ],
  });
  await waitFor('wmix confirmed jobH1 1..20 (V1)', async () => (await jobView(PORT1, jobH1.job.id)).confirmedCount === 20);

  // Restart S1 on the SAME data dir, this time booting the V2 fixture: new
  // jobs use V2, existing jobs stay pinned to V1.
  s1b.kill('SIGKILL');
  await sleep(400);
  const s1c = startServer('S1', PORT1, join(RUN, 's1'), 12, 15000, FIXTURE_V2);
  await waitHealthy(PORT1, s1c);
  console.log(`· S1 restarted with fixture V2 (${V2}) on the same data dir`);

  const cur2 = await api(PORT1, 'GET', '/fixtures/current');
  check('restarted service reports V2 as current', cur2.status === 200 && cur2.body.version === V2);
  const archived = readdirSync(join(RUN, 's1', 'fixtures')).sort();
  check('both fixture generations archived in the data dir (copies do not grow with job count)',
    archived.length === 2 && archived.includes(`${V1}.json`) && archived.includes(`${V2}.json`),
    JSON.stringify(archived));
  const v1Served = await api(PORT1, 'GET', `/fixtures/${V1}`);
  check('old generation is still served to workers that only hold the new file',
    v1Served.status === 200 && v1Served.body.seed === fx.seed && v1Served.body.version === V1);
  const vUnknown = await api(PORT1, 'GET', '/fixtures/no-such-generation');
  check('unknown generation -> 404 FIXTURE_UNAVAILABLE',
    vUnknown.status === 404 && vUnknown.body.error === 'FIXTURE_UNAVAILABLE');

  const viewH1mid = await jobView(PORT1, jobH1.job.id);
  const viewH2mid = await jobView(PORT1, jobH2.job.id);
  check('old jobs keep their V1 pin after the fixture swap',
    viewH1mid.fixtureVersion === V1 && viewH2mid.fixtureVersion === V1);
  check('unexpired pre-restart lease survived the restart with its assignment',
    viewH1mid.segments[0].state === 'leased' && viewH1mid.segments[0].owner === 'wmix');

  // A second worker that only has V2 locally: it must fetch V1 from the
  // service. It finishes the split head of jobH2, waits while the scheduler
  // returns the tail to that front lease, requeries (its lease now covers the
  // merged range), and completes the remainder -- then claims another V1 job,
  // reusing the already-downloaded generation. Split/return/claim all inherit
  // the owning job's fixture version.
  const wnew = runWorker('wnew', PORT1, {
    fixture: FIXTURE_V2,
    steps: [
      { claim: { jobId: jobH2.job.id } },
      { submitAll: true }, // head [1,30]
      { waitFile: join(RUN, 'mergeH') },
      { requery: true }, // lease now covers the merged [1,60] again
      { submitAll: true }, // tail 31..60 under the same V1 token + fixture
      { release: true },
      { claim: { jobId: jobH4.job.id } },
      { submitAll: true }, // same V1 generation, second claim -> reused
      { release: true },
    ],
  });
  const waitHeadDone = waitFor('wnew finished the split head (1..30)',
    async () => (await jobView(PORT1, jobH2.job.id)).confirmedCount === 30);
  await waitHeadDone;
  const mergeH = await api(PORT1, 'POST', `/segments/${segH2tail}/return-to-front`, {}, true);
  check('return-to-front merges the tail into the front V1 lease and frees a slot',
    mergeH.status === 200 && mergeH.body.front.end === 60, JSON.stringify(mergeH.body));
  writeFileSync(join(RUN, 'mergeH'), 'go');

  // Fresh V2 jobs, including a billion-tile one (interval-level as before).
  const jobH3 = (await api(PORT1, 'POST', '/jobs', { start: 1, end: 45 })).body;
  const jobHbig = (await api(PORT1, 'POST', '/jobs', { start: 1, end: 1_000_000_000 })).body;
  check('new jobs are stamped V2 while old jobs stay V1',
    jobH3.job.fixtureVersion === V2 && jobHbig.job.fixtureVersion === V2);
  const splitBigH = await api(PORT1, 'POST', `/segments/${jobHbig.segment.id}/splits`, { fromTile: 500_000_000 }, true);
  check('billion-tile V2 job still scheduled with interval records',
    splitBigH.status === 201 && splitBigH.body.spawned.start === 500_000_000, JSON.stringify(splitBigH.body));

  // Publish the V2 job id for wmix's run-time claim (it is still on waitFile).
  writeFileSync(jobH3IdFile, jobH3.job.id);

  const wnewDone = await wnew.done;
  check('V2-only worker downloaded V1 from the service and worked V1 portions',
    wnewDone.code === 0 && wnewDone.output.includes(`fixture=${V1.slice(0, 8)} (downloaded)`),
    wnewDone.output.split('\n').filter((l) => l.includes('fixture=')).join(' | '));
  check('second V1 claim reused the already-downloaded fixture (one download total)',
    /downloads=1/.test(wnewDone.output) &&
    (wnewDone.output.match(new RegExp(`fixture=${V1.slice(0, 8)} \\(reused\\)`)) ?? []).length >= 1,
    wnewDone.output);
  const viewH2after = await jobView(PORT1, jobH2.job.id);
  const viewH4 = await jobView(PORT1, jobH4.job.id);
  check('split V1 job completed against V1 by the V2-only worker',
    viewH2after.complete === true && viewH2after.fixtureVersion === V1);
  check('second V1 job completed with the reused generation',
    viewH4.complete === true && viewH4.fixtureVersion === V1);

  // Release the restart-surviving worker: it finishes jobH1 under its original
  // token, then claims and completes the V2 job in the same process.
  writeFileSync(join(RUN, 'resumeH'), 'go');
  const wmixDone = await wmix.done;
  check('same default worker mixed two generations in one process',
    wmixDone.code === 0 && wmixDone.output.includes(`fixture=${V1.slice(0, 8)}`) &&
    wmixDone.output.includes(`fixture=${V2.slice(0, 8)}`));
  check('wmix reused the local V1 fixture and downloaded V2 exactly once',
    /downloads=1/.test(wmixDone.output) && wmixDone.output.includes(`fixture=${V2.slice(0, 8)} (downloaded)`) &&
    wmixDone.output.includes(`fixture=${V1.slice(0, 8)} (reused)`),
    wmixDone.output.split('\n').filter((l) => l.includes('fixture=')).join(' | '));

  const viewH1 = await jobView(PORT1, jobH1.job.id);
  const viewH3 = await jobView(PORT1, jobH3.job.id);
  check('V1 job completed and stays verified against V1 (pre-restart lease submitted after restart)',
    viewH1.complete === true && viewH1.fixtureVersion === V1);
  check('V2 job completed and is verified against V2',
    viewH3.complete === true && viewH3.fixtureVersion === V2);

  // Same-numbered tiles keep two isolated values per generation.
  const t7v1 = await api(PORT1, 'GET', `/jobs/${jobH1.job.id}/tiles/7`);
  const t7v2 = await api(PORT1, 'GET', `/jobs/${jobH3.job.id}/tiles/7`);
  check('same tile number holds different confirmed values under the two fixtures',
    t7v1.body.confirmed === true && t7v2.body.confirmed === true &&
    t7v1.body.value === expectedValue(fx, 7) && t7v2.body.value === expectedValue(fxV2, 7) &&
    t7v1.body.value !== t7v2.body.value,
    `v1=${t7v1.body.value} v2=${t7v2.body.value}`);
  const t42v1 = await api(PORT1, 'GET', `/jobs/${jobH1.job.id}/tiles/42`);
  const t42v2 = await api(PORT1, 'GET', `/jobs/${jobH3.job.id}/tiles/42`);
  check('both generations confirm tile 42 with their own pinned override',
    t42v1.body.fixtureVersion === V1 && t42v2.body.fixtureVersion === V2 &&
    t42v1.body.value === fx.overrides['42'] && t42v2.body.value === fxV2.overrides['42'] &&
    t42v1.body.value !== t42v2.body.value,
    `v1=${JSON.stringify(t42v1.body)} v2=${JSON.stringify(t42v2.body)}`);

  // The worker-level caches are keyed per version: wmix touched the same tile
  // numbers in both generations and keeps separate entries for each.
  const cacheLine = wmixDone.output.split('\n').find((l) => l.includes('cachePerVersion='));
  check('worker value cache is isolated per fixture version (same tile numbers, two entries)',
    !!cacheLine && cacheLine.includes(`${V1.slice(0, 8)}=`) && cacheLine.includes(`${V2.slice(0, 8)}=`),
    cacheLine ?? 'no cache line');

  // A submission computed with the wrong generation is rejected as MISMATCH,
  // never confirmed against the job's pinned fixture. Claiming a split portion
  // inherits the owning job's fixture version.
  const claimH = await api(PORT1, 'POST', '/claims', { workerId: 'wh2', jobId: jobHbig.job.id, leaseMs: 30000 });
  check('claim on a split V2 portion inherits the job fixture version',
    claimH.status === 201 && claimH.body.fixtureVersion === V2);
  const wrongGen = await api(PORT1, 'POST', `/segments/${claimH.body.segment.id}/submissions`, {
    token: claimH.body.token, batchId: 'h-wrong-gen',
    results: [{ tile: 1, value: expectedValue(fx, 1) }], // V1 value sent to a V2 job
  });
  check('value from the old fixture is rejected against a V2 job (MISMATCH)',
    wrongGen.status === 200 && wrongGen.body.outcome.rejected[0]?.reason === 'MISMATCH' &&
    wrongGen.body.outcome.confirmed.length === 0, JSON.stringify(wrongGen.body.outcome));
  const rightGen = await api(PORT1, 'POST', `/segments/${claimH.body.segment.id}/submissions`, {
    token: claimH.body.token, batchId: 'h-right-gen',
    results: [{ tile: 1, value: expectedValue(fxV2, 1) }],
  });
  check('value from the correct generation confirms',
    rightGen.status === 200 && rightGen.body.outcome.confirmed.length === 1);

  // Archive count stays at two no matter how many jobs were created.
  const archivedFinal = readdirSync(join(RUN, 's1', 'fixtures'));
  check('fixture archive copies never grow with the number of jobs',
    archivedFinal.length === 2, JSON.stringify(archivedFinal));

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
