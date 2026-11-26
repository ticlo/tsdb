import {NodeFileBackend} from './backend.ts';
import {normalizeSeriesConfig, NumericSeries, ValueSeries} from './series.ts';
import {FileTsdbStore, type TsdbStore} from './store.ts';
import {ServerCalendar, toEpochMs} from './time.ts';
import type {
  NumericColumnResult,
  NumericQueryOptions,
  NumericQueryResult,
  SeriesConfig,
  SeriesMeta,
  TimestampInput,
  TsdbOptions,
  ValueCodec,
  ValueQueryOptions,
  ValueQueryResult,
} from './types.ts';

interface CatalogFile {
  version: 1;
  timezone: string;
  weekStartsOn: 0 | 1;
  nextSeq: number;
  series: Record<string, SeriesMeta>;
}

const defaultCodec: ValueCodec = {
  stringify: JSON.stringify,
  parse: JSON.parse,
};

function makeDirKey(seq: number, id: string): string {
  const safe = id.replace(/[^a-zA-Z0-9_-]/g, '_').slice(0, 32) || 's';
  return `${seq}_${safe}`;
}

export class Tsdb {
  readonly calendar: ServerCalendar;
  private readonly store: TsdbStore;
  private readonly valueCodec: ValueCodec;
  private readonly options: TsdbOptions;
  private readonly numericSeries = new Map<string, NumericSeries>();
  private readonly valueSeries = new Map<string, ValueSeries>();
  private readonly catalog: CatalogFile;
  private flushTimer: ReturnType<typeof setInterval> | null = null;
  private closed = false;

  private constructor(store: TsdbStore, options: TsdbOptions, catalog: CatalogFile) {
    this.store = store;
    this.valueCodec = options.valueCodec ?? defaultCodec;
    this.options = options;
    this.catalog = catalog;
    this.calendar = new ServerCalendar(catalog.timezone, catalog.weekStartsOn);
  }

  static async open(options: TsdbOptions): Promise<Tsdb> {
    const store =
      options.store ??
      (options.backend
        ? new FileTsdbStore(options.backend)
        : options.dir
          ? new FileTsdbStore(new NodeFileBackend(options.dir))
          : null);
    if (!store) {
      throw new Error('Tsdb.open requires `dir`, `backend`, or `store`');
    }
    await store.open();

    let catalog = await store.readCatalog<CatalogFile>();
    if (!catalog) {
      const cal = new ServerCalendar(options.timezone, options.weekStartsOn ?? 1);
      catalog = {
        version: 1,
        timezone: cal.timezone,
        weekStartsOn: cal.weekStartsOn,
        nextSeq: 1,
        series: {},
      };
      await store.writeCatalog(catalog);
    }

    const db = new Tsdb(store, options, catalog);
    for (const meta of Object.values(catalog.series)) {
      await db.loadSeriesInstance(meta);
    }

    const intervalMs = options.flushIntervalMs ?? 1000;
    if (intervalMs > 0) {
      db.flushTimer = setInterval(() => {
        void db.flush();
      }, intervalMs);
      db.flushTimer.unref?.();
    }
    return db;
  }

  private async loadSeriesInstance(meta: SeriesMeta): Promise<NumericSeries | ValueSeries> {
    if (meta.config.kind === 'value') {
      const s = new ValueSeries(meta, this.store, this.calendar, this.valueCodec);
      await s.open();
      this.valueSeries.set(meta.id, s);
      return s;
    }
    const s = new NumericSeries(meta, this.store, this.calendar);
    await s.open();
    this.numericSeries.set(meta.id, s);
    return s;
  }

  async createSeries(id: string, config: SeriesConfig): Promise<SeriesMeta> {
    if (this.closed) throw new Error('Tsdb is closed');
    const existing = this.catalog.series[id];
    if (existing) {
      if (existing.config.kind !== config.kind) {
        throw new Error(`Series "${id}" already exists with kind "${existing.config.kind}"`);
      }
      return existing;
    }
    const normalized = normalizeSeriesConfig(config, this.options.defaultSeriesConfig);
    const meta: SeriesMeta = {
      id,
      dirKey: makeDirKey(this.catalog.nextSeq++, id),
      config: normalized,
    };
    this.catalog.series[id] = meta;
    await this.loadSeriesInstance(meta);
    await this.store.writeCatalog(this.catalog);
    return meta;
  }

  ensureSeries(id: string, config: SeriesConfig): Promise<SeriesMeta> {
    const existing = this.catalog.series[id];
    if (existing) {
      if (existing.config.kind !== config.kind) {
        return Promise.reject(new Error(`Series "${id}" already exists with kind "${existing.config.kind}"`));
      }
      return Promise.resolve(existing);
    }
    return this.createSeries(id, config);
  }

  hasSeries(id: string): boolean {
    return Object.hasOwn(this.catalog.series, id);
  }

  getSeriesMeta(id: string): SeriesMeta | undefined {
    return this.catalog.series[id];
  }

  listSeries(): SeriesMeta[] {
    return Object.values(this.catalog.series);
  }

  async deleteSeries(id: string): Promise<void> {
    const meta = this.catalog.series[id];
    if (!meta) return;
    const num = this.numericSeries.get(id);
    if (num) {
      await num.close();
      this.numericSeries.delete(id);
    }
    const val = this.valueSeries.get(id);
    if (val) {
      await val.close();
      this.valueSeries.delete(id);
    }
    delete this.catalog.series[id];
    await this.store.writeCatalog(this.catalog);
    await this.store.deleteSeriesData(meta);
  }

  write(id: string, ts: TimestampInput, value: unknown): void {
    const tsMs = toEpochMs(ts);
    const num = this.numericSeries.get(id);
    if (num) {
      if (typeof value !== 'number' && typeof value !== 'boolean') {
        throw new Error(`Numeric series "${id}" requires number or boolean value`);
      }
      num.write(tsMs, value);
      return;
    }
    const val = this.valueSeries.get(id);
    if (val) {
      val.write(tsMs, value);
      return;
    }
    throw new Error(`Unknown series: ${id}`);
  }

  writeNumeric(id: string, ts: TimestampInput, value: number | boolean): void {
    const num = this.numericSeries.get(id);
    if (!num) {
      throw new Error(`Unknown numeric series: ${id}`);
    }
    num.write(toEpochMs(ts), value);
  }

  writeBatch(id: string, entries: ReadonlyArray<{ts: TimestampInput; value: unknown}>): void {
    const num = this.numericSeries.get(id);
    if (num) {
      for (let i = 0; i < entries.length; ++i) {
        const {ts, value} = entries[i];
        num.write(toEpochMs(ts), value as number | boolean);
      }
      return;
    }
    const val = this.valueSeries.get(id);
    if (val) {
      for (let i = 0; i < entries.length; ++i) {
        const {ts, value} = entries[i];
        val.write(toEpochMs(ts), value);
      }
      return;
    }
    throw new Error(`Unknown series: ${id}`);
  }

  markInterruption(id: string, ts?: TimestampInput): void {
    const num = this.numericSeries.get(id);
    if (!num) {
      throw new Error(`Unknown numeric series: ${id}`);
    }
    num.markInterruption(ts !== undefined ? toEpochMs(ts) : undefined);
  }

  queryNumericColumns(id: string, options: NumericQueryOptions): Promise<NumericColumnResult> {
    const num = this.numericSeries.get(id);
    if (!num) {
      return Promise.reject(new Error(`Unknown numeric series: ${id}`));
    }
    return num.queryColumns(options);
  }

  queryNumeric(id: string, options: NumericQueryOptions): Promise<NumericQueryResult> {
    const num = this.numericSeries.get(id);
    if (!num) {
      return Promise.reject(new Error(`Unknown numeric series: ${id}`));
    }
    return num.query(options);
  }

  queryValues(id: string, options: ValueQueryOptions): Promise<ValueQueryResult> {
    const val = this.valueSeries.get(id);
    if (!val) {
      return Promise.reject(new Error(`Unknown value series: ${id}`));
    }
    return val.query(options);
  }

  subscribe(id: string, listener: (ts: number, value: unknown) => void): () => void {
    const num = this.numericSeries.get(id);
    if (num) return num.subscribe(listener);
    const val = this.valueSeries.get(id);
    if (val) return val.subscribe(listener);
    throw new Error(`Unknown series: ${id}`);
  }

  async flush(): Promise<void> {
    const tasks: Promise<void>[] = [];
    for (const num of this.numericSeries.values()) {
      if (num.hasDirtyData) tasks.push(num.flush());
    }
    for (const val of this.valueSeries.values()) {
      if (val.hasDirtyData) tasks.push(val.flush());
    }
    if (tasks.length > 0) {
      await Promise.all(tasks);
    }
  }

  async close(): Promise<void> {
    if (this.closed) return;
    if (this.flushTimer) {
      clearInterval(this.flushTimer);
      this.flushTimer = null;
    }
    const closes: Promise<void>[] = [];
    for (const num of this.numericSeries.values()) closes.push(num.close());
    for (const val of this.valueSeries.values()) closes.push(val.close());
    await Promise.all(closes);
    await this.store.close?.();
    this.closed = true;
  }
}
