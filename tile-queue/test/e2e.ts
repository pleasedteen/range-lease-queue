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

function runWorker(name: string, port: number | number[], opts: { jobId?: string; steps: unknown[] }): WorkerHandle {
  const ports = Array.isArray(port) ? port : [port];
  const args = [
    '--disable-warning=ExperimentalWarning',
    join(ROOT, 'src', 'worker.ts'),
    '--server', ports.map((p) => `http://127.0.0.1:${p}`).join(','),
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
  banner('Phase H — two service entries on one shared queue (HA over one DATA_DIR)');

  // Two independent service processes, different ports, SAME state directory.
  const HA_DIR = join(RUN, 'ha');
  const PORT_HA1 = PORT2 + 1100;
  const PORT_HA2 = PORT2 + 1200;
  const ha1 = startServer('HA1', PORT_HA1, HA_DIR, 3, 60000);
  await waitHealthy(PORT_HA1, ha1);
  const ha2 = startServer('HA2', PORT_HA2, HA_DIR, 3, 60000);
  await waitHealthy(PORT_HA2, ha2);
  console.log(`· HA1 :${PORT_HA1} and HA2 :${PORT_HA2} share ${HA_DIR} (maxSegments=3, leaseMs=60000)`);

  // --- H1: any entry sees changes confirmed through the other ---------------
  const jobH = (await api(PORT_HA1, 'POST', '/jobs', { start: 1, end: 80 })).body;
  check('job H created through entry HA1', !!jobH.job?.id);
  const viewViaHA2 = await api(PORT_HA2, 'GET', `/jobs/${jobH.job.id}`);
  check('entry HA2 immediately sees the job created at HA1 (shared durable state)',
    viewViaHA2.status === 200 && viewViaHA2.body.segments?.length === 1);

  const claimH = await api(PORT_HA2, 'POST', '/claims', { workerId: 'hx', jobId: jobH.job.id, leaseMs: 60000, claimId: 'h-claim-1' });
  check('segment claimed through entry HA2', claimH.status === 201 && claimH.body.replayed === false);
  const subH = await api(PORT_HA1, 'POST', `/segments/${claimH.body.segment.id}/submissions`, {
    token: claimH.body.token, batchId: 'h-batch-1', results: resultsFor(1, 20),
  });
  check('submission with the HA2 lease accepted through HA1', subH.status === 200 && subH.body.outcome.confirmed.length === 20);
  const progressViaHA2 = await api(PORT_HA2, 'GET', `/jobs/${jobH.job.id}`);
  check('HA2 shows the progress confirmed via HA1 (20 tiles)', progressViaHA2.body.confirmedCount === 20);

  // --- H2: claim idempotency — lost claim response replayed at either entry -
  const retrySameClaimHA1 = await api(PORT_HA1, 'POST', '/claims', { workerId: 'hx', jobId: jobH.job.id, leaseMs: 60000, claimId: 'h-claim-1' });
  check('same claimId retried at HA1 replays the ORIGINAL lease (same token/epoch, replayed=true)',
    retrySameClaimHA1.status === 201 && retrySameClaimHA1.body.replayed === true &&
    retrySameClaimHA1.body.token === claimH.body.token &&
    retrySameClaimHA1.body.segment.id === claimH.body.segment.id,
    JSON.stringify(retrySameClaimHA1.body));
  const retrySameClaimHA2 = await api(PORT_HA2, 'POST', '/claims', { workerId: 'hx', jobId: jobH.job.id, leaseMs: 60000, claimId: 'h-claim-1' });
  check('the replay is entry-independent: HA2 returns the same lease too',
    retrySameClaimHA2.body.replayed === true && retrySameClaimHA2.body.token === claimH.body.token);

  // --- H3: cross-entry races for the last claim slot: exactly one winner ----
  // Queue cap is 3; job H already holds one slot (2 of 3 left).

  // H3a: concurrent job creation across entries fighting for the LAST slot.
  // Take one more slot first so the queue sits at 2/3, leaving exactly one.
  const jH2 = (await api(PORT_HA1, 'POST', '/jobs', { start: 101, end: 110 })).body;
  check('one more job brings the 3-cap queue to 2 portions', !!jH2.job?.id);
  const statsBeforeRace = (await api(PORT_HA2, 'GET', '/stats')).body;
  check('exactly one slot remains before the race', statsBeforeRace.segmentsUsed === 2,
    JSON.stringify(statsBeforeRace));
  const raceJob = await Promise.all([
    api(PORT_HA1, 'POST', '/jobs', { start: 301, end: 310 }),
    api(PORT_HA2, 'POST', '/jobs', { start: 401, end: 410 }),
  ]);
  const acceptedJobs = raceJob.filter((r) => r.status === 201);
  const fullJobs = raceJob.filter((r) => r.status === 409 && r.body.error === 'QUEUE_FULL');
  check('concurrent cross-entry job creation: exactly one accepted, one receives 409 QUEUE_FULL',
    acceptedJobs.length === 1 && fullJobs.length === 1,
    raceJob.map((r) => `${r.status}:${r.body.error ?? 'ok'}`).join(' '));

  // H3b: concurrent splits across entries racing for the last slot.
  // Complete jH2 to free one slot (back to 2/3), then split at both entries.
  const claimFill = await api(PORT_HA1, 'POST', '/claims', { workerId: 'hf', jobId: jH2.job.id, leaseMs: 60000 });
  await api(PORT_HA1, 'POST', `/segments/${claimFill.body.segment.id}/submissions`, {
    token: claimFill.body.token, batchId: 'h-fill', results: resultsFor(101, 110),
  });
  const statsMid = (await api(PORT_HA2, 'GET', '/stats')).body;
  check('completing a job freed one portion slot (3-cap queue back to 2)',
    statsMid.segmentsUsed === 2, JSON.stringify(statsMid));
  const raceSplit = await Promise.all([
    api(PORT_HA1, 'POST', `/segments/${claimH.body.segment.id}/splits`, { fromTile: 25 }, true),
    api(PORT_HA2, 'POST', `/segments/${claimH.body.segment.id}/splits`, { fromTile: 25 }, true),
  ]);
  const splitWins = raceSplit.filter((r) => r.status === 201);
  const splitLosses = raceSplit.filter((r) => r.status === 409 && r.body.error === 'QUEUE_FULL');
  check('concurrent cross-entry splits for the last slot: one succeeds, one gets 409 QUEUE_FULL',
    splitWins.length === 1 && splitLosses.length === 1,
    raceSplit.map((r) => `${r.status}:${r.body.error ?? 'ok'}`).join(' '));
  // The loser's split must not have partially taken effect.
  const segCountAfter = ((await api(PORT_HA1, 'GET', `/jobs/${jobH.job.id}`)).body.segments as any[]).length;
  check('the losing split created no segment (single shared settlement order)', segCountAfter === 2);

  // --- H4: lost claim response across entries — worker retries, same lease ---
  // Free a slot by completing the race-winning job, then create H4.
  const winnerJobId = acceptedJobs[0].body.job.id;
  const claimWinner = await api(PORT_HA2, 'POST', '/claims', { workerId: 'hw', jobId: winnerJobId, leaseMs: 60000 });
  const winnerStart = acceptedJobs[0].body.job.start;
  await api(PORT_HA2, 'POST', `/segments/${claimWinner.body.segment.id}/submissions`, {
    token: claimWinner.body.token, batchId: 'h-winner', results: resultsFor(winnerStart, winnerStart + 9),
  });
  const jobH4 = (await api(PORT_HA1, 'POST', '/jobs', { start: 501, end: 560 })).body;
  check('capacity freed: job H4 [501,560] accepted for the failover worker', !!jobH4.job?.id, JSON.stringify(jobH4));

  // A worker configured with both entries. It claims through HA1, then HA1 is
  // killed while the worker holds an unexpired lease; the worker retries its
  // next request at HA2 without restarting and keeps the same lease.
  const wHA = runWorker('wha', [PORT_HA1, PORT_HA2], {
    jobId: jobH4.job.id,
    steps: [
      { claim: { leaseMs: 60000 } },
      { waitFile: join(RUN, 'resumeHA') },
      { submitAll: true }, // continues under the SAME token after failover
    ],
  });
  await waitFor('wha holds a lease on job H4', async () => {
    const v = await api(PORT_HA2, 'GET', `/jobs/${jobH4.job.id}`);
    return v.body?.segments?.some((s: any) => s.state === 'leased' && s.owner === 'wha') === true;
  });
  const leaseAtHA2 = (await api(PORT_HA2, 'GET', `/jobs/${jobH4.job.id}`)).body.segments.find((s: any) => s.owner === 'wha');
  check('worker claimed through the HA entries', !!leaseAtHA2);

  // Kill HA1 while the worker holds its lease: the lease must survive.
  ha1.kill('SIGKILL');
  await sleep(400);
  const healthHA1 = await fetch(`http://127.0.0.1:${PORT_HA1}/health`).then(() => false).catch(() => true);
  check('HA1 process is down', healthHA1);
  const leaseAfterKill = await api(PORT_HA2, 'GET', `/segments/${leaseAtHA2.id}?token=${leaseAtHA2.token ?? ''}`);
  check('unexpired lease remains valid at the surviving entry (no worker restart)',
    leaseAfterKill.status === 200 && leaseAfterKill.body.state === 'leased' && leaseAfterKill.body.leaseValid === true);

  // --- H5: worker switches entry without restart, confirmed progress stands --
  writeFileSync(join(RUN, 'resumeHA'), 'go');
  const whaResult = await wHA.done;
  check('worker failed over to HA2 on its own and finished the portion (no restart, same lease)',
    whaResult.code === 0 && whaResult.output.includes('trying http://127.0.0.1:'));
  const viewH4 = await api(PORT_HA2, 'GET', `/jobs/${jobH4.job.id}`);
  check('job H4 fully confirmed via the surviving entry; confirmed progress never rolled back',
    viewH4.body.complete === true && viewH4.body.confirmedCount === 60 &&
    JSON.stringify(viewH4.body.confirmedRanges) === '[[501,560]]');

  // A restarted HA1 rejoins the same queue and immediately serves current state.
  const ha1b = startServer('HA1', PORT_HA1, HA_DIR, 3, 60000);
  await waitHealthy(PORT_HA1, ha1b);
  const viewH4viaHA1 = await api(PORT_HA1, 'GET', `/jobs/${jobH4.job.id}`);
  check('restarted HA1 rejoined and shows the state advanced while it was down',
    viewH4viaHA1.status === 200 && viewH4viaHA1.body.complete === true &&
    viewH4viaHA1.body.confirmedCount === 60);
  const crossReplay = await api(PORT_HA1, 'POST', `/segments/${claimH.body.segment.id}/submissions`, {
    token: claimH.body.token, batchId: 'h-batch-1', results: resultsFor(1, 20),
  });
  check('idempotent batch replay also works across entries (h-batch-1 replayed at restarted HA1)',
    crossReplay.status === 200 && crossReplay.body.replay === true &&
    crossReplay.body.outcome.confirmed.length === 20);

  // --- H6: real lost-claim-response failover — same request at the other
  // entry returns the original lease instead of a new assignment -------------
  const jobH6 = (await api(PORT_HA2, 'POST', '/jobs', { start: 701, end: 740 })).body;
  check('job H6 [701,740] accepted for the lost-response scenario', !!jobH6.job?.id, JSON.stringify(jobH6));
  const whb = runWorker('whb', [PORT_HA1, PORT_HA2], {
    jobId: jobH6.job.id,
    steps: [
      { claim: { leaseMs: 60000, claimId: 'whb-stable-claim-1' } }, // lands at HA1
      { waitFile: join(RUN, 'resumeHB') },
      // The SAME claim request (same claimId) retried through HA2 after the
      // entry failover: must return the original lease, not a new assignment.
      { claim: { leaseMs: 60000, claimId: 'whb-stable-claim-1' } },
      { submitAll: true },
    ],
  });
  await waitFor('whb holds a lease on job H6', async () => {
    const v = await api(PORT_HA2, 'GET', `/jobs/${jobH6.job.id}`);
    return v.body?.segments?.some((s: any) => s.state === 'leased' && s.owner === 'whb') === true;
  });
  const leaseHB = (await api(PORT_HA2, 'GET', `/jobs/${jobH6.job.id}`)).body.segments.find((s: any) => s.owner === 'whb');
  ha1b.kill('SIGKILL'); // entry that served the original claim disappears
  await sleep(400);
  writeFileSync(join(RUN, 'resumeHB'), 'go');
  const whbResult = await whb.done;
  check('retried claim after entry failover returned the original lease (replayed, same token)',
    whbResult.code === 0 && /replayed seg/.test(whbResult.output) &&
    !/took over/.test(whbResult.output),
    whbResult.output.split('\n').filter((l) => l.includes('seg')).join(' | '));
  const viewH6 = await api(PORT_HA2, 'GET', `/jobs/${jobH6.job.id}`);
  check('job H6 completed through the surviving entry under the recovered lease',
    viewH6.body.complete === true && viewH6.body.confirmedCount === 40 &&
    viewH6.body.segments.every((s: any) => s.epoch <= 2),
    JSON.stringify(viewH6.body.segments));

  ha2.kill('SIGKILL');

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
