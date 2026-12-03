// Tile-validation queue service.
//
//   PORT           listen port                 (default 8641)
//   DATA_DIR       durable state directory     (default ./data)
//   FIXTURE_PATH   project fixture file        (default ./fixtures/project-fixture.json)
//   MAX_SEGMENTS   global cap on independently claimable portions (default 64)
//   LEASE_MS       default lease duration      (default 30000)
//   MAX_LEASE_MS   max lease a worker may ask  (default 300000)
//   SCHEDULER_KEY  shared key for scheduler ops (default "dev-scheduler-key")
//
// All handlers mutate state synchronously once the request body is parsed, so
// submissions, splits and returns are settled strictly in the order they take
// effect. Every mutation is persisted before the response is sent.

import { createServer, type IncomingMessage, type ServerResponse } from 'node:http';
import { existsSync, mkdirSync, writeFileSync } from 'node:fs';
import { resolve, join } from 'node:path';
import { loadFixture, expectedValue, fixtureVersion, isSafeVersion, type Fixture } from './fixture.ts';
import { Store } from './model.ts';

const env = process.env;
const cfg = {
  port: Number(env.PORT ?? 8641),
  dataDir: resolve(env.DATA_DIR ?? './data'),
  fixturePath: resolve(env.FIXTURE_PATH ?? './fixtures/project-fixture.json'),
  maxSegments: Number(env.MAX_SEGMENTS ?? 64),
  defaultLeaseMs: Number(env.LEASE_MS ?? 30_000),
  maxLeaseMs: Number(env.MAX_LEASE_MS ?? 300_000),
  schedulerKey: env.SCHEDULER_KEY ?? 'dev-scheduler-key',
  maxBatchSize: Number(env.MAX_BATCH_SIZE ?? 2000),
};

// --- fixture generations -----------------------------------------------------
// The booted fixture is "current": new jobs are stamped with its version and
// verified against it. It is archived in the data directory so that after the
// service is restarted with a *newer* fixture, jobs from the old generation
// keep verifying against their original values -- and workers that only hold
// the newest file can fetch the old generation from the service.
const currentFixture = loadFixture(cfg.fixturePath);
const currentVersion = fixtureVersion(currentFixture);
const fixtureDir = join(cfg.dataDir, 'fixtures');
mkdirSync(fixtureDir, { recursive: true });
const archivePath = (version: string) => join(fixtureDir, `${version}.json`);
writeFileSync(archivePath(currentVersion), JSON.stringify(currentFixture, null, 2));

const fixtureCache = new Map<string, Fixture>([[currentVersion, currentFixture]]);

/** Load a generation lazily from the archive; one parse per version, cached. */
function fixtureFor(version: string): Fixture | null {
  const hit = fixtureCache.get(version);
  if (hit) return hit;
  if (!isSafeVersion(version)) return null;
  const path = archivePath(version);
  if (!existsSync(path)) return null;
  try {
    const fx = loadFixture(path);
    fixtureCache.set(version, fx);
    return fx;
  } catch {
    return null;
  }
}

const store = new Store(cfg.dataDir, {
  maxSegments: cfg.maxSegments,
  defaultLeaseMs: cfg.defaultLeaseMs,
  maxLeaseMs: cfg.maxLeaseMs,
  maxBatchSize: cfg.maxBatchSize,
  currentFixtureVersion: currentVersion,
  expected: (tile, version) => {
    const fx = fixtureFor(version);
    return fx ? expectedValue(fx, tile) : null;
  },
});

function send(res: ServerResponse, status: number, body: unknown): void {
  const payload = JSON.stringify(body);
  res.writeHead(status, { 'content-type': 'application/json' });
  res.end(payload);
}

function readBody(req: IncomingMessage): Promise<unknown> {
  return new Promise((resolvePromise, reject) => {
    const chunks: Buffer[] = [];
    let size = 0;
    req.on('data', (c: Buffer) => {
      size += c.length;
      if (size > 8 * 1024 * 1024) {
        reject(new Error('PAYLOAD_TOO_LARGE'));
        req.destroy();
        return;
      }
      chunks.push(c);
    });
    req.on('end', () => {
      if (chunks.length === 0) return resolvePromise({});
      try {
        resolvePromise(JSON.parse(Buffer.concat(chunks).toString('utf8')));
      } catch {
        reject(new Error('BAD_JSON'));
      }
    });
    req.on('error', reject);
  });
}

const startedAt = Date.now();

const server = createServer(async (req, res) => {
  const url = new URL(req.url ?? '/', 'http://localhost');
  const path = url.pathname;
  const method = req.method ?? 'GET';
  try {
    // -- health & stats -----------------------------------------------------
    if (method === 'GET' && path === '/health') {
      return send(res, 200, { ok: true, now: Date.now(), uptimeMs: Date.now() - startedAt });
    }
    if (method === 'GET' && path === '/stats') {
      return send(res, 200, { ...store.stats(), uptimeMs: Date.now() - startedAt });
    }

    // -- fixture generations -------------------------------------------------
    if (method === 'GET' && path === '/fixtures/current') {
      return send(res, 200, {
        version: currentVersion,
        seed: currentFixture.seed,
        overrideCount: Object.keys(currentFixture.overrides).length,
      });
    }
    {
      const mFx = path.match(/^\/fixtures\/([^/]+)$/);
      if (method === 'GET' && mFx) {
        const version = decodeURIComponent(mFx[1]);
        const fx = fixtureFor(version);
        if (!fx) return send(res, 404, { error: 'FIXTURE_UNAVAILABLE', message: `no archived fixture generation ${version}` });
        return send(res, 200, { ...fx, version });
      }
    }

    // -- jobs ---------------------------------------------------------------
    if (method === 'POST' && path === '/jobs') {
      const body = (await readBody(req)) as { start?: number; end?: number };
      const out = store.createJob(body.start as number, body.end as number);
      if (!out.ok) return send(res, out.status, out);
      console.log(`[svc] job ${out.job.id.slice(0, 8)} range [${out.job.start}, ${out.job.end}] accepted`);
      return send(res, 201, out);
    }
    let m = path.match(/^\/jobs\/([0-9a-f-]+)$/);
    if (method === 'GET' && m) {
      const view = store.jobView(m[1]);
      return view ? send(res, 200, view) : send(res, 404, { error: 'UNKNOWN_JOB' });
    }
    m = path.match(/^\/jobs\/([0-9a-f-]+)\/tiles\/(-?\d+)$/);
    if (method === 'GET' && m) {
      const view = store.tileView(m[1], Number(m[2]));
      return view ? send(res, 200, view) : send(res, 404, { error: 'UNKNOWN_JOB' });
    }

    // -- claims -------------------------------------------------------------
    if (method === 'POST' && path === '/claims') {
      const body = (await readBody(req)) as { workerId?: string; jobId?: string; leaseMs?: number };
      if (!body.workerId || typeof body.workerId !== 'string') {
        return send(res, 400, { error: 'BAD_BODY', message: 'workerId is required' });
      }
      const out = store.claim(body.workerId, body.jobId, body.leaseMs);
      if (!out.ok) return send(res, out.status, out);
      console.log(
        `[svc] ${body.workerId} ${out.takeover ? 'took over' : 'claimed'} seg ${out.segment.id.slice(0, 8)} ` +
        `[${out.segment.start}, ${out.segment.end}] epoch=${out.segment.epoch}`,
      );
      return send(res, 201, out);
    }

    // -- segments -----------------------------------------------------------
    m = path.match(/^\/segments\/([0-9a-f-]+)$/);
    if (method === 'GET' && m) {
      const view = store.segmentView(m[1], url.searchParams.get('token') ?? undefined);
      return view ? send(res, 200, view) : send(res, 404, { error: 'UNKNOWN_SEGMENT' });
    }
    m = path.match(/^\/segments\/([0-9a-f-]+)\/submissions$/);
    if (method === 'POST' && m) {
      const body = (await readBody(req)) as { token?: string; batchId?: string; results?: Array<{ tile: number; value: string }> };
      if (!body.token || !body.batchId || !Array.isArray(body.results)) {
        return send(res, 400, { error: 'BAD_BODY', message: 'token, batchId and results[] are required' });
      }
      const out = store.submit(m[1], body.token, body.batchId, body.results);
      if (!out.ok) return send(res, out.status, out);
      const o = out.outcome;
      console.log(
        `[svc] batch ${body.batchId} ${out.replay ? '(replay) ' : ''}` +
        `confirmed=${o.confirmed.length} already=${o.alreadyConfirmed.length} rejected=${o.rejected.length}` +
        (out.jobComplete ? ' JOB-COMPLETE' : ''),
      );
      return send(res, 200, out);
    }
    m = path.match(/^\/segments\/([0-9a-f-]+)\/release$/);
    if (method === 'POST' && m) {
      const body = (await readBody(req)) as { token?: string };
      const out = store.release(m[1], String(body.token ?? ''));
      if (!out.ok) return send(res, out.status, out);
      return send(res, 200, out);
    }

    // -- scheduler operations (shared key) -----------------------------------
    m = path.match(/^\/segments\/([0-9a-f-]+)\/(splits|return-to-front)$/);
    if (method === 'POST' && m) {
      if (req.headers['x-scheduler-key'] !== cfg.schedulerKey) {
        return send(res, 403, { error: 'FORBIDDEN', message: 'valid x-scheduler-key required' });
      }
      if (m[2] === 'splits') {
        const body = (await readBody(req)) as { fromTile?: number };
        const out = store.split(m[1], body.fromTile as number);
        if (!out.ok) return send(res, out.status, out);
        console.log(
          `[svc] split seg ${out.retained.id.slice(0, 8)} -> retained [${out.retained.start}, ${out.retained.end}] ` +
          `+ spawned ${out.spawned.id.slice(0, 8)} [${out.spawned.start}, ${out.spawned.end}]`,
        );
        return send(res, 201, out);
      }
      const out = store.returnToFront(m[1]);
      if (!out.ok) return send(res, out.status, out);
      console.log(`[svc] seg ${out.removed.slice(0, 8)} returned to front lease ${out.front.id.slice(0, 8)} -> [${out.front.start}, ${out.front.end}]`);
      return send(res, 200, out);
    }

    // -- batches ------------------------------------------------------------
    m = path.match(/^\/batches\/([^/]+)$/);
    if (method === 'GET' && m) {
      const rec = store.batchView(decodeURIComponent(m[1]));
      return rec
        ? send(res, 200, rec)
        : send(res, 404, { error: 'UNKNOWN_BATCH', message: 'no batch recorded under this id' });
    }

    return send(res, 404, { error: 'NOT_FOUND', message: `${method} ${path}` });
  } catch (e) {
    const msg = e instanceof Error ? e.message : String(e);
    if (msg === 'BAD_JSON') return send(res, 400, { error: 'BAD_JSON' });
    if (msg === 'PAYLOAD_TOO_LARGE') return send(res, 413, { error: 'PAYLOAD_TOO_LARGE' });
    console.error('[svc] internal error:', e);
    return send(res, 500, { error: 'INTERNAL', message: msg });
  }
});

server.on('error', (e) => {
  console.error(`[svc] fatal: ${e instanceof Error ? e.message : String(e)}`);
  process.exit(1);
});

server.listen(cfg.port, () => {
  console.log(
    `[svc] tile-validation queue listening on :${cfg.port}  data=${cfg.dataDir}  ` +
    `maxSegments=${cfg.maxSegments} leaseMs=${cfg.defaultLeaseMs} ` +
    `fixture=${cfg.fixturePath} version=${currentVersion}`,
  );
});
