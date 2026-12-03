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
const PORT3 = PORT2 + 500;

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

function startServer(name: string, port: number, dataDir: string, maxSegments: number, leaseMs: number): ChildProcess {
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

function runWorker(name: string, port: number, opts: { jobId?: string; steps: unknown[] }): WorkerHandle {
  const args = [
    '--disable-warning=ExperimentalWarning',
    join(ROOT, 'src', 'worker.ts'),
    '--server', `http://127.0.0.1:${port}`,
    '--worker-id', name,
    '--fixture', FIXTURE,
    '--steps', JSON.stringify(opts.steps),
  ];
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
  let s1 = startServer('S1', PORT1, join(RUN, 's1'), 10, 15000);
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
  s1 = startServer('S1', PORT1, join(RUN, 's1'), 10, 15000); // same data dir
  await waitHealthy(PORT1, s1);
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
  banner('Phase H — slow-portion racing: overlapping tails, interleaved confirms, offline peers');

  // ---------------------------------------------------------- Phase H1 -----
  banner('Phase H1 — race tail dispatched to an idle worker; both sides confirm in interleaved batches');
  const jobH1 = (await api(PORT1, 'POST', '/jobs', { start: 1, end: 200 })).body;
  check('job H1 [1,200] accepted', !!jobH1.job?.id);
  const segH1 = jobH1.segment.id;

  const w11 = runWorker('w11', PORT1, {
    jobId: jobH1.job.id,
    steps: [
      { claim: { leaseMs: 30000 } },
      { submitN: 20 }, // confirms 1..20, then slows down
      { waitFile: join(RUN, 'raceH1-1') },
      { requery: true },
      { submitN: 20 }, // tiles 51..70: 41..50 already confirmed by the racer
      { waitFile: join(RUN, 'raceH1-2') },
      { requery: true }, // 111..120 just confirmed by the racer
      { submitN: 20 }, // skips 111..120, sends 121..140
      { waitFile: join(RUN, 'raceH1-3') },
      { requery: true },
      { submitAll: true }, // finishes whatever remains under its original token
    ],
  });
  await waitFor('w11 confirmed 1..20', async () => (await jobView(PORT1, jobH1.job.id)).confirmedCount === 20);

  const raceH1 = await api(PORT1, 'POST', `/segments/${segH1}/racing`, {}, true);
  check('racing tail [21,200] spawned while the original lease keeps [1,200]',
    raceH1.status === 201 &&
    raceH1.body.racing.kind === 'racing' &&
    raceH1.body.racing.start === 21 && raceH1.body.racing.end === 200 &&
    raceH1.body.original.start === 1 && raceH1.body.original.end === 200 &&
    raceH1.body.original.owner === 'w11',
    JSON.stringify(raceH1.body));
  check('racing dispatch occupied a queue slot',
    (await api(PORT1, 'GET', '/stats')).body.racingPortions === 1);
  const raceH1again = await api(PORT1, 'POST', `/segments/${segH1}/racing`, {}, true);
  check('a second race on the same portion -> 409 RACE_CONFLICT',
    raceH1again.status === 409 && raceH1again.body.error === 'RACE_CONFLICT');

  const w12 = runWorker('w12', PORT1, {
    jobId: jobH1.job.id,
    steps: [
      { claim: { leaseMs: 30000 } }, // claims the racing tail [21,200]
      { submitN: 30 }, // confirms 21..50
      { waitFile: join(RUN, 'raceH1-r1') },
      { submitN: 40 }, // 51..70 alreadyConfirmed (w11 got there first), then confirms 71..90
      { waitFile: join(RUN, 'raceH1-r2') },
      { submitN: 30 }, // confirms 91..110, then 111..120
      { release: true }, // racing tail still has gaps: released back as available
    ],
  });
  await waitFor('racer w12 confirmed 21..50', async () => (await jobView(PORT1, jobH1.job.id)).confirmedCount === 50);
  writeFileSync(join(RUN, 'raceH1-1'), 'go');
  await waitFor('interleaved: w11 confirmed 51..70, count reaches 70',
    async () => (await jobView(PORT1, jobH1.job.id)).confirmedCount === 70);
  writeFileSync(join(RUN, 'raceH1-r1'), 'go');
  await waitFor('interleaved: w12 confirmed 71..90 (51..70 only alreadyConfirmed), count reaches 90',
    async () => (await jobView(PORT1, jobH1.job.id)).confirmedCount === 90);

  writeFileSync(join(RUN, 'raceH1-r2'), 'go');
  await waitFor('w12 confirmed 91..120', async () => (await jobView(PORT1, jobH1.job.id)).confirmedCount === 120);
  writeFileSync(join(RUN, 'raceH1-2'), 'go');
  await waitFor('w11 skipped 111..120 and confirmed 121..140',
    async () => (await jobView(PORT1, jobH1.job.id)).confirmedCount === 140);
  const w12r = await w12.done;
  check('racer released the still-gapped racing portion cleanly', w12r.code === 0);
  check('each overlapping tile counted on its first valid confirmation only (no double count)',
    (await jobView(PORT1, jobH1.job.id)).confirmedCount === 140);

  writeFileSync(join(RUN, 'raceH1-3'), 'go');
  const w11r = await w11.done;
  const viewH1 = await jobView(PORT1, jobH1.job.id);
  check('job H1 completes only once the whole original range [1,200] is confirmed',
    w11r.code === 0 && viewH1.complete === true && JSON.stringify(viewH1.confirmedRanges) === '[[1,200]]');
  const statsH1 = (await api(PORT1, 'GET', '/stats')).body;
  check('racing slot released when the tail work finished', statsH1.racingPortions === 0);

  // ---------------------------------------------------------- Phase H2 -----
  banner('Phase H2 — one side goes offline; the other finishes the overlap under its still-valid lease');
  const jobH2 = (await api(PORT1, 'POST', '/jobs', { start: 1, end: 150 })).body;
  const slowH2 = await api(PORT1, 'POST', '/claims', { workerId: 'w13', jobId: jobH2.job.id, leaseMs: 30000 });
  const segH2 = slowH2.body.segment.id;
  const tokH2 = slowH2.body.token;
  const subH2a = await api(PORT1, 'POST', `/segments/${segH2}/submissions`, {
    token: tokH2, batchId: 'h2-slow-1', results: resultsFor(1, 30),
  });
  check('slow side confirmed 1..30', subH2a.status === 200 && subH2a.body.outcome.confirmed.length === 30);

  const raceH2 = await api(PORT1, 'POST', `/segments/${segH2}/racing`, { fromTile: 31 }, true);
  check('racing tail [31,150] dispatched', raceH2.status === 201 && raceH2.body.racing.start === 31);

  const w14 = runWorker('w14', PORT1, {
    jobId: jobH2.job.id,
    steps: [
      { claim: { leaseMs: 1500 } }, // short lease; this racer will "go offline" past expiry
      { submitN: 25 }, // confirms 31..55
      { waitFile: join(RUN, 'raceH2-offline') }, // stays parked until the test says so
      { submitAll: true }, // lease is dead by then: LeaseLost -> re-claim
      { release: true },
    ],
  });
  await waitFor('racer w14 confirmed 31..55', async () => (await jobView(PORT1, jobH2.job.id)).confirmedCount === 55);

  // The slow side's valid lease still covers the original [1,150]: overlapping
  // submissions into the racing area must be accepted; first confirm wins.
  const subH2b = await api(PORT1, 'POST', `/segments/${segH2}/submissions`, {
    token: tokH2, batchId: 'h2-slow-2', results: resultsFor(46, 70),
  });
  check('slow side confirms into the racing overlap under the original token',
    subH2b.status === 200 &&
    subH2b.body.outcome.confirmed.length === 15 && // 56..70 newly confirmed
    subH2b.body.outcome.alreadyConfirmed.length === 10, // 46..55 first confirmed by w14
    JSON.stringify(subH2b.body.outcome));

  const statsH2beforeExpiry = (await api(PORT1, 'GET', '/stats')).body;
  await sleep(1700); // w14's short lease expires while it is still parked (offline)
  const viewH2mid = await jobView(PORT1, jobH2.job.id);
  const racingH2 = viewH2mid.segments.find((s: any) => s.kind === 'racing');
  const statsH2expired = (await api(PORT1, 'GET', '/stats')).body;
  check('expired racing portion no longer counts against the cap (record kept until next claim, original lease untouched)',
    statsH2expired.segmentsUsed === statsH2beforeExpiry.segmentsUsed - 1 &&
    statsH2expired.racingPortions === 1 &&
    racingH2.state === 'leased' && racingH2.owner === 'w14' &&
    viewH2mid.segments.find((s: any) => s.owner === 'w13').end === 150,
    JSON.stringify(statsH2expired));

  const nextClaimH2 = await api(PORT1, 'POST', '/claims', { workerId: 'w13b', jobId: jobH2.job.id, leaseMs: 30000 });
  check('next claim sweeps the expired racing tail; nothing else claimable -> NO_WORK (original lease still valid)',
    nextClaimH2.status === 404 && nextClaimH2.body.error === 'NO_WORK');
  check('swept racing tail released its slot',
    (await api(PORT1, 'GET', '/stats')).body.racingPortions === 0);

  writeFileSync(join(RUN, 'raceH2-offline'), 'go'); // w14 wakes up after its lease died
  const w14r = await w14.done;
  check('offline racer exited cleanly once its swept portion could not be re-claimed', w14r.code === 0);

  const subH2c = await api(PORT1, 'POST', `/segments/${segH2}/submissions`, {
    token: tokH2, batchId: 'h2-slow-3', results: resultsFor(71, 150),
  });
  const viewH2 = await jobView(PORT1, jobH2.job.id);
  check('still-valid original side alone completes the job across the former overlap',
    subH2c.status === 200 && viewH2.complete === true && JSON.stringify(viewH2.confirmedRanges) === '[[1,150]]');

  // ---------------------------------------------------------- Phase H3 -----
  banner('Phase H3 — racing slot released on lease expiry; next claim purges it and picks other work');
  const jobH3 = (await api(PORT1, 'POST', '/jobs', { start: 1, end: 80 })).body;
  const jobH3b = (await api(PORT1, 'POST', '/jobs', { start: 200, end: 220 })).body;
  check('two H3 jobs accepted', !!jobH3.job?.id && !!jobH3b.job?.id);
  const slowH3 = await api(PORT1, 'POST', '/claims', { workerId: 'w15', jobId: jobH3.job.id, leaseMs: 30000 });
  await api(PORT1, 'POST', `/segments/${slowH3.body.segment.id}/submissions`, {
    token: slowH3.body.token, batchId: 'h3-slow', results: resultsFor(1, 10),
  });
  const raceH3 = await api(PORT1, 'POST', `/segments/${slowH3.body.segment.id}/racing`, {}, true);
  check('racing tail created for H3', raceH3.status === 201);
  const w15 = runWorker('w15b', PORT1, {
    jobId: jobH3.job.id,
    steps: [{ claim: { leaseMs: 1200 } }, { waitFile: join(RUN, 'raceH3-die') }, { submitAll: true }],
  });
  await waitFor('racer claimed the H3 racing tail', async () => {
    const v = await jobView(PORT1, jobH3.job.id);
    return v.segments.some((s: any) => s.kind === 'racing' && s.owner === 'w15b');
  });
  await sleep(1400); // racing lease expires; racer is still parked
  const reclaimH3 = await api(PORT1, 'POST', '/claims', { workerId: 'w15c', leaseMs: 30000 });
  check('next claim purged the expired racing tail and gave the idle worker a normal portion',
    reclaimH3.status === 201 && reclaimH3.body.segment.kind === 'normal' &&
    reclaimH3.body.takeover === false,
    JSON.stringify(reclaimH3.body.segment));
  const statsH3after = await api(PORT1, 'GET', '/stats');
  check('purged racing tail released its slot (racing record gone, count back within cap)',
    statsH3after.body.racingPortions === 0 && statsH3after.body.segmentsUsed <= statsH3after.body.maxSegments);
  writeFileSync(join(RUN, 'raceH3-die'), 'go'); // parked racer wakes: its portion was deleted -> exits on NO_WORK
  const w15r = await w15.done;
  check('parked racer whose portion was swept re-claimed, found no work and exited cleanly', w15r.code === 0);

  // ---------------------------------------------------------- Phase H4 -----
  banner('Phase H4 — restart restores confirmed results and both sides\' unexpired leases');
  const jobH4 = (await api(PORT1, 'POST', '/jobs', { start: 1, end: 200 })).body;
  const segH4 = jobH4.segment.id;
  const w16 = runWorker('w16', PORT1, {
    jobId: jobH4.job.id,
    steps: [
      { claim: { leaseMs: 30000 } },
      { submitN: 20 }, // 1..20, then waits until the restart is over
      { waitFile: join(RUN, 'raceH4-1') },
      { requery: true },
      { submitAll: true },
      { release: true },
    ],
  });
  await waitFor('w16 confirmed 1..20', async () => (await jobView(PORT1, jobH4.job.id)).confirmedCount === 20);
  await api(PORT1, 'POST', `/segments/${segH4}/racing`, {}, true);
  const w17 = runWorker('w17', PORT1, {
    jobId: jobH4.job.id,
    steps: [
      { claim: { leaseMs: 30000 } },
      { submitN: 20 }, // racing side confirms 21..40, then waits too
      { waitFile: join(RUN, 'raceH4-r1') },
      { requery: true },
      { submitAll: true },
      { release: true },
    ],
  });
  await waitFor('w17 racing confirmed 21..40', async () => (await jobView(PORT1, jobH4.job.id)).confirmedCount === 40);

  s1.kill('SIGKILL');
  await sleep(400);
  s1 = startServer('S1', PORT1, join(RUN, 's1'), 10, 15000);
  await waitHealthy(PORT1, s1);
  console.log('· S1 restarted again with racing state on disk');

  const viewH4after = await jobView(PORT1, jobH4.job.id);
  check('confirmed results survived the restart', viewH4after.confirmedCount === 40 && !viewH4after.complete);
  check('both unexpired leases recovered (original + racing, both still leased)',
    viewH4after.segments.length === 2 &&
    viewH4after.segments.every((s: any) => s.state === 'leased' && (s.expiresAt ?? 0) > Date.now()) &&
    viewH4after.segments.some((s: any) => s.kind === 'racing' && s.owner === 'w17') &&
    viewH4after.segments.some((s: any) => s.kind === 'normal' && s.owner === 'w16'),
    JSON.stringify(viewH4after.segments));

  writeFileSync(join(RUN, 'raceH4-r1'), 'go');
  writeFileSync(join(RUN, 'raceH4-1'), 'go');
  const [w16r, w17r] = await Promise.all([w16.done, w17.done]);
  const viewH4 = await jobView(PORT1, jobH4.job.id);
  check('both sides kept confirming under pre-restart tokens and the job completed',
    w16r.code === 0 && w17r.code === 0 && viewH4.complete === true &&
    JSON.stringify(viewH4.confirmedRanges) === '[[1,200]]');

  // ---------------------------------------------------------- Phase H5 -----
  banner('Phase H5 — racing dispatch counts against the global cap (fresh server, maxSegments=2)');
  const s3 = startServer('S3', PORT3, join(RUN, 's3'), 2, 5000);
  await waitHealthy(PORT3, s3);
  console.log(`· S3 up on :${PORT3} (maxSegments=2)`);
  const jH5a = (await api(PORT3, 'POST', '/jobs', { start: 1, end: 60 })).body;
  const jH5b = (await api(PORT3, 'POST', '/jobs', { start: 61, end: 90 })).body;
  check('two jobs fill the two slots', !!jH5a.job && !!jH5b.job);
  const claimH5 = await api(PORT3, 'POST', '/claims', { workerId: 'w18', jobId: jH5a.job.id, leaseMs: 30000 });
  const raceFull = await api(PORT3, 'POST', `/segments/${claimH5.body.segment.id}/racing`, {}, true);
  check('racing tail at the cap -> 409 QUEUE_FULL',
    raceFull.status === 409 && raceFull.body.error === 'QUEUE_FULL');
  const finishH5b = await api(PORT3, 'POST', '/claims', { workerId: 'w19', jobId: jH5b.job.id, leaseMs: 30000 });
  const subH5b = await api(PORT3, 'POST', `/segments/${finishH5b.body.segment.id}/submissions`, {
    token: finishH5b.body.token, batchId: 'h5b', results: resultsFor(61, 90),
  });
  check('completing the second job freed a slot', subH5b.body.jobComplete === true);
  const raceOk = await api(PORT3, 'POST', `/segments/${claimH5.body.segment.id}/racing`, {}, true);
  check('racing tail accepted once a slot is free', raceOk.status === 201 && raceOk.body.racing.kind === 'racing');
  const subH5a = await api(PORT3, 'POST', `/segments/${claimH5.body.segment.id}/submissions`, {
    token: claimH5.body.token, batchId: 'h5a', results: resultsFor(1, 60),
  });
  check('original lease finishes the whole job and the racing slot is released',
    subH5a.body.jobComplete === true && (await api(PORT3, 'GET', '/stats')).body.racingPortions === 0);
  s3.kill('SIGKILL');

  // ---------------------------------------------------------- Phase H6 -----
  banner('Phase H6 — default worker loops cope with a racing tail (portion swept mid-work)');
  const jobH6 = (await api(PORT1, 'POST', '/jobs', { start: 1, end: 240 })).body;
  check('job H6 [1,240] accepted', !!jobH6.job?.id);
  await api(PORT1, 'POST', `/segments/${jobH6.segment.id}/racing`, {}, true);

  const w20 = runWorker('w20', PORT1, { jobId: jobH6.job.id, steps: [{ loop: true }] });
  const w21 = runWorker('w21', PORT1, { jobId: jobH6.job.id, steps: [{ loop: true }] });
  const [r20, r21] = await Promise.all([w20.done, w21.done]);
  check('both racing worker processes exited cleanly (one may find its portion swept away)',
    r20.code === 0 && r21.code === 0);
  const viewH6 = await jobView(PORT1, jobH6.job.id);
  check('raced job completes with every tile confirmed exactly once',
    viewH6.complete === true && JSON.stringify(viewH6.confirmedRanges) === '[[1,240]]' &&
    viewH6.confirmedCount === 240);
  const rejectedBatches = (r20.output + r21.output).split('\n').filter((l) => /rejected=[1-9]/.test(l));
  check('no wasted rejected work in the race (all submissions accepted or deduplicated)',
    rejectedBatches.length === 0, rejectedBatches.join(' | '));

  // ---------------------------------------------------------- Phase H7 -----
  banner('Phase H7 — default skip behaviour: workers re-sync todo, duplicate work stays within one in-flight batch');
  const jobH7 = (await api(PORT1, 'POST', '/jobs', { start: 1, end: 300 })).body;
  check('job H7 [1,300] accepted', !!jobH7.job?.id);
  const segH7 = jobH7.segment.id;
  const w22 = runWorker('w22', PORT1, {
    jobId: jobH7.job.id,
    steps: [
      { claim: { leaseMs: 30000 } },
      { submitN: 40 }, // original side: 1..40, then parks
      { waitFile: join(RUN, 'raceH7-1') },
      { requery: true },
      { submitAll: true }, // default path: skips everything the racer confirmed
      { release: true },
    ],
  });
  await waitFor('w22 confirmed 1..40', async () => (await jobView(PORT1, jobH7.job.id)).confirmedCount === 40);
  await api(PORT1, 'POST', `/segments/${segH7}/racing`, {}, true);
  const w23 = runWorker('w23', PORT1, {
    jobId: jobH7.job.id,
    steps: [
      { claim: { leaseMs: 30000 } },
      { submitAll: true }, // racer drives the racing tail all the way to 300
      { release: true },
    ],
  });
  await w23.done;
  const viewH7racer = await jobView(PORT1, jobH7.job.id);
  check('racer alone confirmed 41..300 while the original side was parked',
    viewH7racer.confirmedCount === 300 && viewH7racer.complete === true);
  writeFileSync(join(RUN, 'raceH7-1'), 'go');
  const w22r = await w22.done;
  check('original worker woke, re-synced todo and found nothing left (no recomputation storm)',
    w22r.code === 0 && /nothing left to submit/.test(w22r.output),
    w22r.output.split('\n').filter((l) => l.includes('w22')).slice(-4).join(' / '));

  // Deterministic in-flight overlap: both sides submit a batch covering the
  // same tiles at once; only the first valid confirmation counts and the
  // loser's identical results come back as alreadyConfirmed.
  const jobH7b = (await api(PORT1, 'POST', '/jobs', { start: 1, end: 100 })).body;
  const claimH7bSlow = await api(PORT1, 'POST', '/claims', { workerId: 'w24', jobId: jobH7b.job.id, leaseMs: 30000 });
  await api(PORT1, 'POST', `/segments/${jobH7b.segment.id}/racing`, {}, true);
  const claimH7bRace = await api(PORT1, 'POST', '/claims', { workerId: 'w25', jobId: jobH7b.job.id, leaseMs: 30000 });
  const firstH7b = await api(PORT1, 'POST', `/segments/${claimH7bRace.body.segment.id}/submissions`, {
    token: claimH7bRace.body.token, batchId: 'h7b-racer', results: resultsFor(1, 25),
  });
  check('racer got first valid confirmation of 1..25',
    firstH7b.status === 200 && firstH7b.body.outcome.confirmed.length === 25);
  const secondH7b = await api(PORT1, 'POST', `/segments/${claimH7bSlow.body.segment.id}/submissions`, {
    token: claimH7bSlow.body.token, batchId: 'h7b-slow', results: resultsFor(1, 30),
  });
  check('original side\'s overlapping batch: 1..25 alreadyConfirmed, only 26..30 newly confirmed',
    secondH7b.status === 200 &&
    secondH7b.body.outcome.alreadyConfirmed.length === 25 &&
    secondH7b.body.outcome.confirmed.length === 5,
    JSON.stringify(secondH7b.body.outcome));
  const viewH7b = await jobView(PORT1, jobH7b.job.id);
  check('overlapping confirmations still count each tile once (30, not 55)', viewH7b.confirmedCount === 30);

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
