# ticlo-tsdb

Zero-dependency, performance-first embedded TypeScript time-series database designed for Node.js (`>=24`) and Ticlo history addons.

## Features

- **Numeric (`number`, `boolean` as `0`/`1`) & non-numeric (`value`) series**
- **Configurable storage tiers**:
  - Sparse `raw` binary log (can be disabled)
  - Dense fixed-stride (`56B/slot`) pre-rollup tables for `15s` (default off), `5m` (default off), `1h` (default on), and `1d` (default on)
- **Server-timezone calendar grid** with DST and half-hour offset support
- **Full rollup set**: `avg`, `min`, `max`, `sum`, `count`, `initial`, `final`, `first`, `delta`, `and`, `or`
- **Millisecond precision** inclusive `[start, end]` queries (`...59.999`), `auto` interval selection (`> 64` buckets), and `final` returning next-bucket timestamps
- **Interruption-safe state**: data gaps reset `initial` to the resumed sample rather than carrying stale `final` values across downtime
- **Hybrid recent memory ring cache**: optionally serves/stitches recent fine-grained points when disk only retains coarser tiers (`1h`/`1d`)
- **Global byte size limits**: optional independent limits for numeric raw, non-numeric (`value`) raw, and combined rollups (`storageLimits`), deleting only whole chunks with cross-series time alignment and equal-size tier budgeting
- **Pluggable `ValueCodec` & `TsdbStore`**: pass an external codec (e.g. `jsonesc`) for non-numeric values while strings are stored unescaped via a per-record flag, or swap in a custom `TsdbStore` implementation

## Usage

```ts
import {Tsdb} from 'ticlo-tsdb';

const db = await Tsdb.open({
  dir: './tsdb-data',
  storageLimits: {
    rawNumericMaxBytes: 512 * 1024 * 1024,
    rawValueMaxBytes: 256 * 1024 * 1024,
    rollupMaxBytes: 512 * 1024 * 1024,
    trimTargetRatio: 0.7,
  },
});

await db.createSeries('sensor.temp', {
  kind: 'number',
  raw: true,
  rollup15s: true,
  rollup5m: true,
  rollup1h: true,
  rollup1d: true,
});

const now = Date.now();
db.write('sensor.temp', now, 23.5);

const res = await db.queryNumericColumns('sensor.temp', {
  start: now - 3_600_000,
  end: now,
  interval: '1m',
  rollup: 'avg',
});

const usage = db.getStorageUsage();
await db.enforceStorageLimits();

await db.close();
```

## Development

```bash
npm run build
npm test
npm run bench
```
