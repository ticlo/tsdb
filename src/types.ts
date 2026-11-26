import type {StorageBackend} from './backend.ts';
import type {TsdbStore} from './store.ts';

export type TimestampInput = number | Date | {toMillis(): number};

export type StandardInterval =
  | '15s'
  | '30s'
  | '1m'
  | '5m'
  | '10m'
  | '15m'
  | '30m'
  | '1h'
  | '3h'
  | '6h'
  | '12h'
  | '1d'
  | '1w'
  | '2w'
  | '1n'
  | '3n'
  | '6n'
  | '1y';

export type IntervalUnit = 's' | 'm' | 'h' | 'd' | 'w' | 'n' | 'y';

export type IntervalString = StandardInterval | `${number}${IntervalUnit}`;

export type RollupType =
  | 'avg'
  | 'min'
  | 'max'
  | 'sum'
  | 'count'
  | 'initial'
  | 'final'
  | 'first'
  | 'delta'
  | 'and'
  | 'or';

export type RollupTier = '15s' | '5m' | '1h' | '1d';

export type SeriesKind = 'number' | 'boolean' | 'value';

export type TierOption = boolean | {enabled: boolean; retentionMs?: number};

export type RawOption = boolean | {enabled: boolean; retentionMs?: number; maxRecords?: number};

export type MemoryCacheConfig = boolean | {enabled: boolean; maxEntries?: number; maxAgeMs?: number};

export interface SeriesConfig {
  kind: SeriesKind;
  raw?: RawOption;
  rollup15s?: TierOption;
  rollup5m?: TierOption;
  rollup1h?: TierOption;
  rollup1d?: TierOption;
  memoryCache?: MemoryCacheConfig;
}

export interface NormalizedTierConfig {
  enabled: boolean;
  retentionMs?: number;
}

export interface NormalizedRawConfig {
  enabled: boolean;
  retentionMs?: number;
  maxRecords?: number;
}

export interface NormalizedMemoryCacheConfig {
  enabled: boolean;
  maxEntries: number;
  maxAgeMs?: number;
}

export interface NormalizedSeriesConfig {
  kind: SeriesKind;
  raw: NormalizedRawConfig;
  rollup15s: NormalizedTierConfig;
  rollup5m: NormalizedTierConfig;
  rollup1h: NormalizedTierConfig;
  rollup1d: NormalizedTierConfig;
  memoryCache: NormalizedMemoryCacheConfig;
}

export interface SeriesMeta {
  id: string;
  dirKey: string;
  config: NormalizedSeriesConfig;
}

export interface ValueCodec {
  stringify(value: unknown): string;
  parse(text: string): unknown;
}

export interface EncodedValueRecord {
  ts: number;
  isString: boolean;
  /** Raw string when `isString` is true, codec-encoded text when false, or `null` for `undefined`. */
  payload: string | null;
}

export interface TsdbOptions {
  dir?: string;
  backend?: StorageBackend;
  store?: TsdbStore;
  valueCodec?: ValueCodec;
  timezone?: string;
  weekStartsOn?: 0 | 1;
  flushIntervalMs?: number;
  defaultSeriesConfig?: Partial<Omit<SeriesConfig, 'kind'>>;
}

export interface NumericQueryOptions {
  start: TimestampInput;
  end: TimestampInput;
  interval?: IntervalString | null;
  rollup?: RollupType;
  limit?: number;
  useMemoryCache?: boolean;
}

export interface NumericPoint {
  ts: number;
  value: number;
}

export interface NumericColumnResult {
  timestamps: Float64Array;
  values: Float64Array;
  length: number;
  interval: IntervalString | null;
  fallbackInterval?: IntervalString;
  hybridSplitTs?: number;
  truncated: boolean;
  timezone: string;
}

export interface NumericQueryResult {
  points: NumericPoint[];
  interval: IntervalString | null;
  fallbackInterval?: IntervalString;
  hybridSplitTs?: number;
  truncated: boolean;
  timezone: string;
}

export interface ValueQueryOptions {
  start: TimestampInput;
  end: TimestampInput;
  limit?: number;
  order?: 'asc' | 'desc';
}

export interface ValuePoint {
  ts: number;
  value: unknown;
}

export interface ValueQueryResult {
  points: ValuePoint[];
  truncated: boolean;
  timezone: string;
}
