// Project fixture: the shared source of truth for what each tile's validated
// value must be. Both the queue service (to verify submissions) and the worker
// processes (to compute results) load this same file.
//
// expected(tile) = overrides[tile]  if the fixture pins an explicit value,
//                  sha256("<seed>:<tile>")[:16] otherwise.
//
// Keeping it formula-based means a job covering a billion tile numbers needs
// no per-tile fixture records.

import { createHash } from 'node:crypto';
import { readFileSync } from 'node:fs';

export interface Fixture {
  seed: string;
  overrides: Record<string, string>;
}

export function loadFixture(path: string): Fixture {
  const raw = JSON.parse(readFileSync(path, 'utf8'));
  if (typeof raw.seed !== 'string') throw new Error(`fixture ${path}: missing "seed"`);
  return { seed: raw.seed, overrides: raw.overrides ?? {} };
}

export function expectedValue(fx: Fixture, tile: number): string {
  const pinned = fx.overrides[String(tile)];
  if (pinned !== undefined) return pinned;
  return createHash('sha256').update(`${fx.seed}:${tile}`).digest('hex').slice(0, 16);
}
