// Project fixture: the shared source of truth for what each tile's validated
// value must be. Both the queue service (to verify submissions) and the worker
// processes (to compute results) load this same file.
//
// expected(tile) = overrides[tile]  if the fixture pins an explicit value,
//                  sha256("<seed>:<tile>")[:16] otherwise.
//
// Keeping it formula-based means a job covering a billion tile numbers needs
// no per-tile fixture records.
//
// Fixture generations: a fixture has an immutable *version* identity, taken
// from an explicit "version" field when present, otherwise derived from a
// content hash of seed+overrides. Every job is stamped with the version that
// was current when it was created and keeps being verified against that exact
// generation for its whole lifetime -- even after the service is restarted
// with a newer fixture. The service archives every booted fixture in its data
// directory so old generations stay verifiable and can be re-served to
// workers that never had them locally.

import { createHash } from 'node:crypto';
import { readFileSync } from 'node:fs';

export interface Fixture {
  seed: string;
  overrides: Record<string, string>;
  /** optional explicit immutable version tag; absent => content-hash version */
  version?: string;
}

export function loadFixture(path: string): Fixture {
  const raw = JSON.parse(readFileSync(path, 'utf8'));
  if (typeof raw.seed !== 'string') throw new Error(`fixture ${path}: missing "seed"`);
  return { seed: raw.seed, overrides: raw.overrides ?? {}, version: raw.version };
}

export function expectedValue(fx: Fixture, tile: number): string {
  const pinned = fx.overrides[String(tile)];
  if (pinned !== undefined) return pinned;
  return createHash('sha256').update(`${fx.seed}:${tile}`).digest('hex').slice(0, 16);
}

/**
 * Immutable identity of a fixture generation. An explicit "version" field is
 * used as-is; otherwise the version is a content hash of seed+overrides, so
 * the same file always yields the same id on every host.
 */
export function fixtureVersion(fx: Fixture): string {
  if (typeof fx.version === 'string' && fx.version.length > 0) return fx.version;
  return createHash('sha256')
    .update(JSON.stringify({ seed: fx.seed, overrides: fx.overrides }))
    .digest('hex')
    .slice(0, 16);
}

/** versions are used as archive filenames, so only filename-safe tokens pass */
export function isSafeVersion(version: string): boolean {
  return /^[A-Za-z0-9._-]{1,128}$/.test(version);
}
