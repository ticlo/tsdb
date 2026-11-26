import type {ChunkSizeOptions, RollupTier, StorageLimitOptions} from './types.ts';

const DEFAULT_RAW_NUMERIC_CHUNK_BYTES = 65_536;
const DEFAULT_RAW_VALUE_CHUNK_BYTES = 65_536;
const DEFAULT_ROLLUP_CHUNK_SLOTS = 512;
const ROLLUP_HEADER_BYTES = 64;
const ROLLUP_SLOT_BYTES = 56;
const TIERS_ORDER: readonly RollupTier[] = ['15s', '5m', '1h', '1d'];

export function resolveChunkSizes(
  chunkSize?: ChunkSizeOptions,
  limits?: StorageLimitOptions
): Required<ChunkSizeOptions> {
  const rawNumericChunkBytes =
    chunkSize?.rawNumericChunkBytes !== undefined
      ? Math.max(48, Math.floor(chunkSize.rawNumericChunkBytes))
      : limits?.rawNumericMaxBytes !== undefined
        ? Math.min(DEFAULT_RAW_NUMERIC_CHUNK_BYTES, Math.max(1024, Math.floor(limits.rawNumericMaxBytes / 16)))
        : DEFAULT_RAW_NUMERIC_CHUNK_BYTES;

  const rawValueChunkBytes =
    chunkSize?.rawValueChunkBytes !== undefined
      ? Math.max(128, Math.floor(chunkSize.rawValueChunkBytes))
      : limits?.rawValueMaxBytes !== undefined
        ? Math.min(DEFAULT_RAW_VALUE_CHUNK_BYTES, Math.max(1024, Math.floor(limits.rawValueMaxBytes / 16)))
        : DEFAULT_RAW_VALUE_CHUNK_BYTES;

  const rollupChunkSlots =
    chunkSize?.rollupChunkSlots !== undefined
      ? Math.max(1, Math.floor(chunkSize.rollupChunkSlots))
      : limits?.rollupMaxBytes !== undefined
        ? Math.max(
            4,
            Math.min(
              DEFAULT_ROLLUP_CHUNK_SLOTS,
              Math.floor((Math.floor(limits.rollupMaxBytes / 32) - ROLLUP_HEADER_BYTES) / ROLLUP_SLOT_BYTES)
            )
          )
        : DEFAULT_ROLLUP_CHUNK_SLOTS;

  return {
    rawNumericChunkBytes,
    rawValueChunkBytes,
    rollupChunkSlots,
  };
}

/**
 * Max-min fair water-filling across populated rollup tiers so all active tiers
 * converge toward equal byte budgets while smaller tiers keep 100% of their data.
 */
export function computeTierTargets(
  tierBytes: Record<RollupTier, number>,
  targetTotalBytes: number
): Record<RollupTier, number> {
  const targets: Record<RollupTier, number> = {
    '15s': 0,
    '5m': 0,
    '1h': 0,
    '1d': 0,
  };

  let remainingBudget = Math.max(0, targetTotalBytes);
  const unsettled: RollupTier[] = [];
  for (let i = 0; i < TIERS_ORDER.length; ++i) {
    const tier = TIERS_ORDER[i];
    if (tierBytes[tier] > 0) {
      unsettled.push(tier);
    }
  }

  while (unsettled.length > 0) {
    const fairShare = remainingBudget / unsettled.length;
    let settledAny = false;
    for (let i = unsettled.length - 1; i >= 0; --i) {
      const tier = unsettled[i];
      if (tierBytes[tier] <= fairShare) {
        targets[tier] = tierBytes[tier];
        remainingBudget -= tierBytes[tier];
        unsettled.splice(i, 1);
        settledAny = true;
      }
    }
    if (!settledAny) {
      const cappedShare = Math.floor(remainingBudget / unsettled.length);
      for (let i = 0; i < unsettled.length; ++i) {
        targets[unsettled[i]] = cappedShare;
      }
      break;
    }
  }

  return targets;
}

export interface EvictionCandidate<T> {
  owner: T;
  id: number;
  minKey: number;
  maxKey: number;
  byteSize: number;
  isLastChunkOfOwner: boolean;
}

/**
 * Plans whole-chunk eviction across owners in roughly aligned time order
 * (`maxKey asc`, `minKey asc`) while protecting the live head chunk of active owners.
 */
export function planChunkEviction<T>(
  candidates: ReadonlyArray<EvictionCandidate<T>>,
  currentBytes: number,
  targetBytes: number
): Map<T, number[]> {
  const drops = new Map<T, number[]>();
  if (currentBytes <= targetBytes || candidates.length === 0) {
    return drops;
  }

  let globalNewestMinKey = Number.NEGATIVE_INFINITY;
  for (let i = 0; i < candidates.length; ++i) {
    if (candidates[i].minKey > globalNewestMinKey) {
      globalNewestMinKey = candidates[i].minKey;
    }
  }

  const sorted = candidates.slice().sort((a, b) => a.maxKey - b.maxKey || a.minKey - b.minKey || a.id - b.id);

  let remaining = currentBytes;
  for (let i = 0; i < sorted.length && remaining > targetBytes; ++i) {
    const c = sorted[i];
    if (c.isLastChunkOfOwner && c.maxKey >= globalNewestMinKey) {
      continue;
    }
    let list = drops.get(c.owner);
    if (!list) {
      list = [];
      drops.set(c.owner, list);
    }
    list.push(c.id);
    remaining -= c.byteSize;
  }

  return drops;
}
