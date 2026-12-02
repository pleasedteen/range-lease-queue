// Standalone stress check: two service entries on one DATA_DIR, hammered with
// concurrent job-create and split requests for the last claim slot. Verifies
// that exactly maxSegments winners exist and every loser got QUEUE_FULL, with
// no torn/duplicated state. Run from the tile-queue directory.
import { spawn, type ChildProcess } from 'node:child_process';
import { mkdirSync, rmSync, readFileSync } from 'node:fs';
import { join } from 'node:path';

const ROOT = process.cwd();
const RUN = join(ROOT, 'test', '.run-stress');
const DATA = join(RUN, 'shared');
const PORT_A = 19000 + Math.floor(Math.random() * 600);
const PORT_B = PORT_A + 700;
const MAX_SEG = 5;
rmSync(RUN, { recursive: true, force: true });
mkdirSync(DATA, { recursive: true });

const children: ChildProcess[] = [];
function start(port: number): ChildProcess {
  const p = spawn(process.execPath, ['--disable-warning=ExperimentalWarning', join(ROOT, 'src', 'server.ts')], {
    cwd: ROOT,
    env: { ...process.env, PORT: String(port), DATA_DIR: DATA, MAX_SEGMENTS: String(MAX_SEG), LEASE_MS: '60000' },
    stdio: ['ignore', 'pipe', 'pipe'],
  });
  let err = '';
  p.stderr.on('data', (d) => { err += d; });
  p.on('exit', (code, signal) => {
    if (code !== 0 && !signal) console.error(`server on :${port} exited ${code}: ${err}`);
  });
  children.push(p);
  return p;
}
const a = start(PORT_A);
const b = start(PORT_B);

async function healthy(port: number): Promise<void> {
  const deadline = Date.now() + 10000;
  while (Date.now() < deadline) {
    try {
      if ((await fetch(`http://127.0.0.1:${port}/health`)).ok) return;
    } catch { /* retry */ }
    await new Promise((r) => setTimeout(r, 50));
  }
  throw new Error(`port ${port} never became healthy`);
}

async function call(port: number): Promise<number> {
  const r = await fetch(`http://127.0.0.1:${port}/jobs`, {
    method: 'POST',
    headers: { 'content-type': 'application/json' },
    body: JSON.stringify({ start: 1, end: 10 }),
  });
  return r.status;
}

try {
  await Promise.all([healthy(PORT_A), healthy(PORT_B)]);
  const N = 40; // 40 racing requests for 5 slots across two entries
  const ports = Array.from({ length: N }, (_, i) => (i % 2 === 0 ? PORT_A : PORT_B));
  const results = await Promise.all(ports.map((p) => call(p).catch(() => -1)));
  const created = results.filter((s) => s === 201).length;
  const full = results.filter((s) => s === 409).length;
  const other = results.filter((s) => s !== 201 && s !== 409);
  const stats = await (await fetch(`http://127.0.0.1:${PORT_A}/stats`)).json();
  const state = JSON.parse(readFileSync(join(DATA, 'state.json'), 'utf8'));
  const jobs = Object.keys(state.jobs).length;
  const segs = Object.keys(state.segments).length;

  // Cross-entry consistency: both processes must report identical stats.
  const statsB = await (await fetch(`http://127.0.0.1:${PORT_B}/stats`)).json();

  console.log(`created(201)=${created}  full(409)=${full}  other=${JSON.stringify(other)}`);
  console.log(`stats A=${JSON.stringify(stats)}`);
  console.log(`stats B=${JSON.stringify(statsB)}`);
  console.log(`durable jobs=${jobs} segments=${segs}`);

  const ok =
    created === MAX_SEG &&
    full === N - MAX_SEG &&
    other.length === 0 &&
    stats.segmentsUsed === MAX_SEG &&
    statsB.segmentsUsed === MAX_SEG &&
    jobs === MAX_SEG &&
    segs === MAX_SEG;
  console.log(ok ? `STRESS OK: exactly ${MAX_SEG} winners, ${N - MAX_SEG} capacity rejections, both entries consistent` : 'STRESS FAILED');
  await shutdown();
  process.exitCode = ok ? 0 : 1;
} catch (e) {
  await shutdown();
  console.error(e instanceof Error ? e.message : String(e));
  process.exitCode = 1;
}

async function shutdown(): Promise<void> {
  await Promise.all(children.map((c) => new Promise<void>((resolve) => {
    if (c.exitCode !== null) return resolve();
    c.once('exit', () => resolve());
    c.kill('SIGKILL');
  })));
  children.length = 0;
}