import assert from 'node:assert/strict';
import fs from 'node:fs/promises';
import os from 'node:os';
import path from 'node:path';
import {afterEach, describe, it} from 'node:test';
import {Tsdb} from '../src/index.ts';

describe('NodeFileBackend storage and persistence', () => {
  const tempDirs: string[] = [];

  async function makeTempDir(): Promise<string> {
    const dir = await fs.mkdtemp(path.join(os.tmpdir(), 'ticlo-tsdb-'));
    tempDirs.push(dir);
    return dir;
  }

  afterEach(async () => {
    while (tempDirs.length > 0) {
      const dir = tempDirs.pop()!;
      await fs.rm(dir, {recursive: true, force: true});
    }
  });

  it('persists numeric raw + rollup tiers across close/reopen and treats downtime as interruption', async () => {
    const dir = await makeTempDir();
    const t0 = Date.UTC(2026, 2, 1, 0, 0, 0, 0);

    const db1 = await Tsdb.open({dir, timezone: 'UTC', flushIntervalMs: 0});
    await db1.createSeries('power', {
      kind: 'number',
      raw: true,
      rollup15s: true,
      rollup5m: true,
      rollup1h: true,
      rollup1d: true,
    });
    db1.write('power', t0 + 1_000, 10);
    db1.write('power', t0 + 20_000, 30);
    await db1.close();

    // Reopen and write inside same hour (merges into open hour slot), then close and reopen 2 hours later.
    const db2 = await Tsdb.open({dir, timezone: 'UTC', flushIntervalMs: 0});
    try {
      db2.write('power', t0 + 300_000, 50); // Same hour 0, new 5m slot after downtime -> initial=50!
      const m5 = await db2.queryNumeric('power', {
        start: t0,
        end: t0 + 600_000 - 1,
        interval: '5m',
        rollup: 'initial',
      });
      assert.deepEqual(
        m5.points.map((p) => p.value),
        [10, 50]
      );
    } finally {
      await db2.close();
    }

    const db3 = await Tsdb.open({dir, timezone: 'UTC', flushIntervalMs: 0});
    try {
      db3.write('power', t0 + 2 * 3_600_000 + 1_000, 200);

      const hourly = await db3.queryNumeric('power', {
        start: t0,
        end: t0 + 3 * 3_600_000 - 1,
        interval: '1h',
        rollup: 'initial',
      });
      assert.equal(hourly.points[0].value, 10);
      assert.ok(Number.isNaN(hourly.points[1].value));
      assert.equal(hourly.points[2].value, 200);

      const raw = await db3.queryNumeric('power', {
        start: t0,
        end: t0 + 3 * 3_600_000 - 1,
        interval: null,
        limit: 3,
      });
      assert.equal(raw.truncated, true);
      assert.equal(raw.points.length, 3);
      assert.deepEqual(
        raw.points.map((p) => p.value),
        [10, 30, 50]
      );
    } finally {
      await db3.close();
    }
  });

  it('supports disabling raw, 15s, and 5m individually and enforces retention compaction', async () => {
    const dir = await makeTempDir();
    const db = await Tsdb.open({dir, timezone: 'UTC', flushIntervalMs: 0});
    await db.createSeries('compact', {
      kind: 'number',
      raw: {enabled: true, maxRecords: 10},
      rollup15s: {enabled: true, retentionMs: 60_000},
      rollup5m: false,
      rollup1h: true,
      rollup1d: false,
    });

    const t0 = Date.UTC(2026, 2, 1, 0, 0, 0, 0);
    for (let i = 0; i < 40; ++i) {
      db.write('compact', t0 + i * 15_000, i);
    }
    await db.flush();

    // Check raw was compacted down to <= 10 records.
    const rawRes = await db.queryNumeric('compact', {start: t0, end: t0 + 40 * 15_000, interval: null});
    assert.ok(rawRes.points.length <= 10);
    assert.equal(rawRes.points.at(-1)?.value, 39);

    // Check 15s tier compacted old slots while keeping latest.
    const s15 = await db.queryNumeric('compact', {
      start: t0,
      end: t0 + 40 * 15_000 - 1,
      interval: '15s',
      rollup: 'final',
    });
    assert.ok(s15.points.length < 40);
    assert.equal(s15.points.at(-1)?.value, 39);

    await db.close();
  });

  it('persists non-numeric value series with JSON payloads and limit', async () => {
    const dir = await makeTempDir();
    const t0 = Date.UTC(2026, 2, 1, 0, 0, 0, 0);

    const db1 = await Tsdb.open({dir, timezone: 'UTC', flushIntervalMs: 0});
    await db1.createSeries('events', {kind: 'value'});
    db1.write('events', t0 + 100, 'boot');
    db1.write('events', t0 + 200, {code: 200, tags: ['ok']});
    db1.write('events', t0 + 300, [1, 2, 3]);
    await db1.close();

    const db2 = await Tsdb.open({dir, timezone: 'UTC', flushIntervalMs: 0});
    db2.write('events', t0 + 400, 'live-pending');

    const limited = await db2.queryValues('events', {start: t0, end: t0 + 500, limit: 2});
    assert.equal(limited.truncated, true);
    assert.deepEqual(limited.points, [
      {ts: t0 + 100, value: 'boot'},
      {ts: t0 + 200, value: {code: 200, tags: ['ok']}},
    ]);

    const all = await db2.queryValues('events', {start: t0, end: t0 + 500});
    assert.equal(all.truncated, false);
    assert.deepEqual(all.points, [
      {ts: t0 + 100, value: 'boot'},
      {ts: t0 + 200, value: {code: 200, tags: ['ok']}},
      {ts: t0 + 300, value: [1, 2, 3]},
      {ts: t0 + 400, value: 'live-pending'},
    ]);

    await db2.close();
  });
});
