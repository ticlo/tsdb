import type {StorageBackend, StorageHandle} from './backend.ts';
import type {RollupTierStore} from './store.ts';
import type {RollupTier, StorageChunkInfo} from './types.ts';

export const ROLLUP_HEADER_BYTES = 64;
export const ROLLUP_SLOT_FLOATS = 7;
export const ROLLUP_SLOT_BYTES = ROLLUP_SLOT_FLOATS * 8; // 56 bytes: count, sum, min, max, initial, first, final

export const SLOT_COUNT = 0;
export const SLOT_SUM = 1;
export const SLOT_MIN = 2;
export const SLOT_MAX = 3;
export const SLOT_INITIAL = 4;
export const SLOT_FIRST = 5;
export const SLOT_FINAL = 6;

const MAGIC = 0x504c5254; // 'TRLP' little-endian
const VERSION = 1;

const TIER_CODE: Record<RollupTier, number> = {
  '15s': 1,
  '5m': 2,
  '1h': 3,
  '1d': 4,
};

const IS_LITTLE_ENDIAN = (() => {
  const buf = new ArrayBuffer(4);
  new Uint32Array(buf)[0] = 0x01020304;
  return new Uint8Array(buf)[0] === 0x04;
})();

interface RollupChunkMeta {
  id: number;
  baseSlotId: number;
  slotCount: number;
  byteSize: number;
}

interface RollupManifest {
  version: 1;
  tier: RollupTier;
  slotsPerChunk: number;
  nextChunkId: number;
  chunks: RollupChunkMeta[];
}

export function makeGapSlotsBuffer(numSlots: number): Float64Array {
  const buf = new ArrayBuffer(numSlots * ROLLUP_SLOT_BYTES);
  const f64 = new Float64Array(buf);
  f64.fill(Number.NaN);
  for (let i = 0; i < numSlots; ++i) {
    f64[i * ROLLUP_SLOT_FLOATS + SLOT_COUNT] = 0;
  }
  return f64;
}

export class RollupFile implements RollupTierStore {
  readonly tier: RollupTier;
  private readonly relPrefix: string;
  private readonly backend: StorageBackend;
  private slotsPerChunk: number;

  private chunks: RollupChunkMeta[] = [];
  private nextChunkId = 1;
  private activeHandle: StorageHandle | null = null;
  private activeChunkId = -1;
  private activeDirtyForManifest = false;
  private _byteSize = 0;
  private opened = false;

  private readonly headerBuf = new ArrayBuffer(ROLLUP_HEADER_BYTES);
  private readonly headerU8 = new Uint8Array(this.headerBuf);
  private readonly headerView = new DataView(this.headerBuf);

  constructor(backend: StorageBackend, relPrefix: string, tier: RollupTier, slotsPerChunk = 512) {
    this.backend = backend;
    this.relPrefix = relPrefix;
    this.tier = tier;
    this.slotsPerChunk = Math.max(1, Math.floor(slotsPerChunk));
  }

  get hasData(): boolean {
    return this.chunks.length > 0;
  }

  get baseSlotId(): number {
    return this.chunks.length > 0 ? this.chunks[0].baseSlotId : 0;
  }

  get endSlotId(): number {
    const last = this.chunks[this.chunks.length - 1];
    return last ? last.baseSlotId + last.slotCount : 0;
  }

  get slotCount(): number {
    return this.chunks.length > 0 ? this.endSlotId - this.baseSlotId : 0;
  }

  get byteSize(): number {
    return this._byteSize;
  }

  private get manifestPath(): string {
    return `${this.relPrefix}.manifest.json`;
  }

  private chunkPath(id: number): string {
    return `${this.relPrefix}_${id}.bin`;
  }

  private chunkBucket(slotId: number): number {
    return Math.floor(slotId / this.slotsPerChunk);
  }

  async open(): Promise<void> {
    if (this.opened) return;
    const manifest = await this.backend.readJson<RollupManifest>(this.manifestPath);
    if (manifest) {
      if (manifest.version !== VERSION || manifest.tier !== this.tier) {
        throw new Error(`Incompatible rollup manifest: ${this.manifestPath}`);
      }
      if (manifest.chunks.length > 0) {
        this.slotsPerChunk = Math.max(1, manifest.slotsPerChunk);
      }
      this.nextChunkId = Math.max(1, manifest.nextChunkId);
      this.chunks = manifest.chunks.map((c) => ({...c}));
      this.chunks.sort((a, b) => a.baseSlotId - b.baseSlotId);

      // Reconcile only the active (last) chunk from disk for crash safety.
      const last = this.chunks[this.chunks.length - 1];
      if (last) {
        const handle = await this.backend.open(this.chunkPath(last.id));
        const fileSize = await handle.size();
        if (fileSize >= ROLLUP_HEADER_BYTES) {
          const hdr = await this.readChunkHeader(handle, this.chunkPath(last.id));
          const maxSlotsFromSize = Math.floor((fileSize - ROLLUP_HEADER_BYTES) / ROLLUP_SLOT_BYTES);
          const reconciledCount = Math.min(hdr.slotCount, maxSlotsFromSize);
          last.baseSlotId = hdr.baseSlotId;
          last.slotCount = reconciledCount;
          last.byteSize = ROLLUP_HEADER_BYTES + reconciledCount * ROLLUP_SLOT_BYTES;
          this.activeHandle = handle;
          this.activeChunkId = last.id;
        } else {
          await handle.close();
          await this.backend.remove(this.chunkPath(last.id));
          this.chunks.pop();
        }
      }
    }

    let totalBytes = 0;
    for (let i = 0; i < this.chunks.length; ++i) {
      totalBytes += this.chunks[i].byteSize;
    }
    this._byteSize = totalBytes;
    this.activeDirtyForManifest = false;
    this.opened = true;
  }

  private async writeManifest(): Promise<void> {
    const data: RollupManifest = {
      version: VERSION,
      tier: this.tier,
      slotsPerChunk: this.slotsPerChunk,
      nextChunkId: this.nextChunkId,
      chunks: this.chunks,
    };
    await this.backend.writeJsonAtomic(this.manifestPath, data);
    this.activeDirtyForManifest = false;
  }

  private async readChunkHeader(
    handle: StorageHandle,
    relPath: string
  ): Promise<{baseSlotId: number; slotCount: number}> {
    const readBytes = await handle.read(this.headerU8, 0, ROLLUP_HEADER_BYTES, 0);
    if (readBytes < ROLLUP_HEADER_BYTES || this.headerView.getUint32(0, true) !== MAGIC) {
      throw new Error(`Corrupt rollup file header: ${relPath}`);
    }
    const version = this.headerView.getUint16(4, true);
    const tierCode = this.headerView.getUint16(6, true);
    if (version !== VERSION || tierCode !== TIER_CODE[this.tier]) {
      throw new Error(`Incompatible rollup file header: ${relPath}`);
    }
    return {
      baseSlotId: this.headerView.getFloat64(16, true),
      slotCount: this.headerView.getFloat64(24, true),
    };
  }

  private async writeChunkHeader(handle: StorageHandle, baseSlotId: number, slotCount: number): Promise<void> {
    this.headerU8.fill(0);
    this.headerView.setUint32(0, MAGIC, true);
    this.headerView.setUint16(4, VERSION, true);
    this.headerView.setUint16(6, TIER_CODE[this.tier], true);
    this.headerView.setUint32(8, ROLLUP_SLOT_BYTES, true);
    this.headerView.setFloat64(16, baseSlotId, true);
    this.headerView.setFloat64(24, slotCount, true);
    await handle.write(this.headerU8, 0, ROLLUP_HEADER_BYTES, 0);
  }

  private async ensureActiveHandle(chunkId: number): Promise<StorageHandle> {
    if (this.activeHandle && this.activeChunkId === chunkId) {
      return this.activeHandle;
    }
    if (this.activeHandle) {
      await this.activeHandle.close();
      this.activeHandle = null;
      this.activeChunkId = -1;
    }
    this.activeHandle = await this.backend.open(this.chunkPath(chunkId));
    this.activeChunkId = chunkId;
    return this.activeHandle;
  }

  private findChunkForBucket(bucketIdx: number): number {
    // Fast path: check active/last chunk first.
    const lastIdx = this.chunks.length - 1;
    if (lastIdx >= 0 && this.chunkBucket(this.chunks[lastIdx].baseSlotId) === bucketIdx) {
      return lastIdx;
    }
    let lo = 0;
    let hi = lastIdx;
    while (lo <= hi) {
      const mid = (lo + hi) >>> 1;
      const mb = this.chunkBucket(this.chunks[mid].baseSlotId);
      if (mb === bucketIdx) return mid;
      if (mb < bucketIdx) lo = mid + 1;
      else hi = mid - 1;
    }
    return -1;
  }

  async readLastSlot(): Promise<{slotId: number; data: Float64Array} | null> {
    if (!this.opened) await this.open();
    if (!this.hasData) return null;
    const last = this.chunks[this.chunks.length - 1];
    if (last.slotCount <= 0) return null;
    const lastSlotId = last.baseSlotId + last.slotCount - 1;
    const res = await this.readSlotRange(lastSlotId, lastSlotId);
    if (res.count === 0) return null;
    return {slotId: lastSlotId, data: res.data};
  }

  async writeSlots(startSlotId: number, data: Float64Array, numSlots: number): Promise<void> {
    if (numSlots <= 0) return;
    if (!this.opened) await this.open();

    let manifestDirty = false;
    let cursor = startSlotId;
    const end = startSlotId + numSlots;
    let srcSlotOffset = 0;

    while (cursor < end) {
      const bucketIdx = this.chunkBucket(cursor);
      const bucketEnd = (bucketIdx + 1) * this.slotsPerChunk;
      const writeEnd = Math.min(end, bucketEnd);
      const count = writeEnd - cursor;
      const sliceData =
        srcSlotOffset === 0 && count === numSlots
          ? data
          : data.subarray(srcSlotOffset * ROLLUP_SLOT_FLOATS, (srcSlotOffset + count) * ROLLUP_SLOT_FLOATS);

      const chunkIdx = this.findChunkForBucket(bucketIdx);
      if (chunkIdx >= 0) {
        const chunk = this.chunks[chunkIdx];
        const isLast = chunkIdx === this.chunks.length - 1;
        const handle = isLast
          ? await this.ensureActiveHandle(chunk.id)
          : await this.backend.open(this.chunkPath(chunk.id));
        try {
          const grew = await this.writeIntoChunk(handle, chunk, cursor, sliceData, count);
          if (grew) {
            if (isLast) {
              this.activeDirtyForManifest = true;
            } else {
              manifestDirty = true;
            }
          }
        } finally {
          if (!isLast) {
            await handle.close();
          }
        }
      } else {
        // Create a new chunk aligned to this bucket boundary.
        const isNewLast =
          this.chunks.length === 0 || bucketIdx > this.chunkBucket(this.chunks[this.chunks.length - 1].baseSlotId);
        if (isNewLast && this.activeHandle) {
          await this.activeHandle.close();
          this.activeHandle = null;
          this.activeChunkId = -1;
        }
        const newId = this.nextChunkId++;
        const handle = await this.backend.open(this.chunkPath(newId));
        try {
          const byteSize = ROLLUP_HEADER_BYTES + count * ROLLUP_SLOT_BYTES;
          const chunk: RollupChunkMeta = {
            id: newId,
            baseSlotId: cursor,
            slotCount: count,
            byteSize,
          };
          await this.writeAlignedFloats(handle, ROLLUP_HEADER_BYTES, sliceData, count);
          await this.writeChunkHeader(handle, chunk.baseSlotId, chunk.slotCount);
          if (isNewLast) {
            this.chunks.push(chunk);
            this.activeHandle = handle;
            this.activeChunkId = newId;
          } else {
            // Historical bucket insert: place in sorted order and close handle.
            let insertAt = this.chunks.length;
            for (let i = 0; i < this.chunks.length; ++i) {
              if (this.chunks[i].baseSlotId > chunk.baseSlotId) {
                insertAt = i;
                break;
              }
            }
            this.chunks.splice(insertAt, 0, chunk);
          }
          this._byteSize += byteSize;
          manifestDirty = true;
        } finally {
          if (!isNewLast) {
            await handle.close();
          }
        }
      }

      cursor = writeEnd;
      srcSlotOffset += count;
    }

    if (manifestDirty) {
      await this.writeManifest();
    }
  }

  private async writeIntoChunk(
    handle: StorageHandle,
    chunk: RollupChunkMeta,
    startSlotId: number,
    data: Float64Array,
    numSlots: number
  ): Promise<boolean> {
    const oldEnd = chunk.baseSlotId + chunk.slotCount;
    let headerChanged = false;

    if (startSlotId < chunk.baseSlotId) {
      const prependCount = chunk.baseSlotId - startSlotId;
      const existingBytes = chunk.slotCount * ROLLUP_SLOT_BYTES;
      if (existingBytes > 0) {
        const existingBuf = new Uint8Array(new ArrayBuffer(existingBytes));
        await handle.read(existingBuf, 0, existingBytes, ROLLUP_HEADER_BYTES);
        await handle.write(existingBuf, 0, existingBytes, ROLLUP_HEADER_BYTES + prependCount * ROLLUP_SLOT_BYTES);
      }
      if (prependCount > numSlots) {
        const gap = makeGapSlotsBuffer(prependCount - numSlots);
        await this.writeAlignedFloats(
          handle,
          ROLLUP_HEADER_BYTES + numSlots * ROLLUP_SLOT_BYTES,
          gap,
          prependCount - numSlots
        );
      }
      chunk.baseSlotId = startSlotId;
      chunk.slotCount += prependCount;
      headerChanged = true;
    } else if (startSlotId > oldEnd) {
      const gapCount = startSlotId - oldEnd;
      const batchSlots = Math.min(gapCount, 512);
      const gapChunk = makeGapSlotsBuffer(batchSlots);
      let cursor = oldEnd;
      let remaining = gapCount;
      while (remaining > 0) {
        const batch = Math.min(remaining, batchSlots);
        const offset = ROLLUP_HEADER_BYTES + (cursor - chunk.baseSlotId) * ROLLUP_SLOT_BYTES;
        await this.writeAlignedFloats(handle, offset, gapChunk, batch);
        cursor += batch;
        remaining -= batch;
      }
      chunk.slotCount = startSlotId - chunk.baseSlotId;
      headerChanged = true;
    }

    const writeOffset = ROLLUP_HEADER_BYTES + (startSlotId - chunk.baseSlotId) * ROLLUP_SLOT_BYTES;
    await this.writeAlignedFloats(handle, writeOffset, data, numSlots);

    const newEnd = startSlotId + numSlots;
    if (newEnd > chunk.baseSlotId + chunk.slotCount) {
      chunk.slotCount = newEnd - chunk.baseSlotId;
      headerChanged = true;
    }

    if (headerChanged) {
      const newByteSize = ROLLUP_HEADER_BYTES + chunk.slotCount * ROLLUP_SLOT_BYTES;
      this._byteSize += newByteSize - chunk.byteSize;
      chunk.byteSize = newByteSize;
      await this.writeChunkHeader(handle, chunk.baseSlotId, chunk.slotCount);
    }
    return headerChanged;
  }

  private async writeAlignedFloats(
    handle: StorageHandle,
    position: number,
    data: Float64Array,
    numSlots: number
  ): Promise<void> {
    const byteLen = numSlots * ROLLUP_SLOT_BYTES;
    if (IS_LITTLE_ENDIAN) {
      const bytes = new Uint8Array(data.buffer, data.byteOffset, byteLen);
      await handle.write(bytes, 0, byteLen, position);
      return;
    }
    const scratch = new ArrayBuffer(byteLen);
    const dv = new DataView(scratch);
    const floats = numSlots * ROLLUP_SLOT_FLOATS;
    for (let i = 0; i < floats; ++i) {
      dv.setFloat64(i * 8, data[i], true);
    }
    await handle.write(new Uint8Array(scratch), 0, byteLen, position);
  }

  private async readChunkSlice(
    handle: StorageHandle,
    chunk: RollupChunkMeta,
    fromSlotId: number,
    count: number,
    out: Float64Array,
    outSlotOffset: number
  ): Promise<void> {
    const byteLen = count * ROLLUP_SLOT_BYTES;
    const offset = ROLLUP_HEADER_BYTES + (fromSlotId - chunk.baseSlotId) * ROLLUP_SLOT_BYTES;
    if (IS_LITTLE_ENDIAN) {
      const bytes = new Uint8Array(out.buffer, out.byteOffset + outSlotOffset * ROLLUP_SLOT_BYTES, byteLen);
      await handle.read(bytes, 0, byteLen, offset);
      return;
    }
    const buf = new ArrayBuffer(byteLen);
    const bytesRead = await handle.read(new Uint8Array(buf), 0, byteLen, offset);
    const actualCount = Math.floor(bytesRead / ROLLUP_SLOT_BYTES);
    const dv = new DataView(buf);
    const floats = actualCount * ROLLUP_SLOT_FLOATS;
    const baseFloat = outSlotOffset * ROLLUP_SLOT_FLOATS;
    for (let i = 0; i < floats; ++i) {
      out[baseFloat + i] = dv.getFloat64(i * 8, true);
    }
  }

  async readSlotRange(
    fromSlotId: number,
    toSlotIdInclusive: number
  ): Promise<{firstSlotId: number; data: Float64Array; count: number}> {
    if (!this.opened) await this.open();
    if (!this.hasData || toSlotIdInclusive < this.baseSlotId || fromSlotId >= this.endSlotId) {
      return {firstSlotId: 0, data: new Float64Array(0), count: 0};
    }

    const clampedFrom = Math.max(fromSlotId, this.baseSlotId);
    const clampedTo = Math.min(toSlotIdInclusive, this.endSlotId - 1);
    const totalCount = clampedTo - clampedFrom + 1;
    if (totalCount <= 0) {
      return {firstSlotId: 0, data: new Float64Array(0), count: 0};
    }

    const out = makeGapSlotsBuffer(totalCount);

    // Binary search first chunk with chunkEnd > clampedFrom.
    let lo = 0;
    let hi = this.chunks.length - 1;
    let startIdx = this.chunks.length;
    while (lo <= hi) {
      const mid = (lo + hi) >>> 1;
      const c = this.chunks[mid];
      if (c.baseSlotId + c.slotCount > clampedFrom) {
        startIdx = mid;
        hi = mid - 1;
      } else {
        lo = mid + 1;
      }
    }

    for (let i = startIdx; i < this.chunks.length; ++i) {
      const chunk = this.chunks[i];
      if (chunk.baseSlotId > clampedTo) break;
      const cFrom = Math.max(clampedFrom, chunk.baseSlotId);
      const cTo = Math.min(clampedTo, chunk.baseSlotId + chunk.slotCount - 1);
      const cCount = cTo - cFrom + 1;
      if (cCount <= 0) continue;

      const isActive = chunk.id === this.activeChunkId && this.activeHandle !== null;
      const handle = isActive ? this.activeHandle! : await this.backend.open(this.chunkPath(chunk.id));
      try {
        await this.readChunkSlice(handle, chunk, cFrom, cCount, out, cFrom - clampedFrom);
      } finally {
        if (!isActive) {
          await handle.close();
        }
      }
    }

    return {firstSlotId: clampedFrom, data: out, count: totalCount};
  }

  listChunks(): ReadonlyArray<StorageChunkInfo> {
    return this.chunks.map((c) => ({
      id: c.id,
      minKey: c.baseSlotId,
      maxKey: c.baseSlotId + c.slotCount - 1,
      byteSize: c.byteSize,
      count: c.slotCount,
    }));
  }

  async dropChunks(chunkIds: ReadonlyArray<number>): Promise<void> {
    if (!this.opened) await this.open();
    if (chunkIds.length === 0 || this.chunks.length === 0) return;

    const dropSet = new Set(chunkIds);
    const remaining: RollupChunkMeta[] = [];
    let droppedAny = false;

    for (let i = 0; i < this.chunks.length; ++i) {
      const c = this.chunks[i];
      if (dropSet.has(c.id)) {
        droppedAny = true;
        if (c.id === this.activeChunkId && this.activeHandle) {
          await this.activeHandle.close();
          this.activeHandle = null;
          this.activeChunkId = -1;
        }
        this._byteSize -= c.byteSize;
        await this.backend.remove(this.chunkPath(c.id));
      } else {
        remaining.push(c);
      }
    }

    if (!droppedAny) return;
    this.chunks = remaining;
    await this.writeManifest();
  }

  async compact(keepFromSlotId: number): Promise<void> {
    if (!this.opened) await this.open();
    if (!this.hasData || keepFromSlotId <= this.baseSlotId) return;

    const wholeDrops: number[] = [];
    for (let i = 0; i < this.chunks.length; ++i) {
      const c = this.chunks[i];
      if (c.baseSlotId + c.slotCount <= keepFromSlotId) {
        wholeDrops.push(c.id);
      } else {
        break;
      }
    }
    if (wholeDrops.length > 0) {
      await this.dropChunks(wholeDrops);
    }

    if (this.chunks.length === 0) return;
    const head = this.chunks[0];
    if (head.baseSlotId >= keepFromSlotId) return;

    const dropCount = keepFromSlotId - head.baseSlotId;
    const keepCount = head.slotCount - dropCount;
    const keepBytes = keepCount * ROLLUP_SLOT_BYTES;
    const isActive = head.id === this.activeChunkId && this.activeHandle !== null;
    const handle = isActive ? this.activeHandle! : await this.backend.open(this.chunkPath(head.id));
    try {
      const buf = new Uint8Array(new ArrayBuffer(keepBytes));
      await handle.read(buf, 0, keepBytes, ROLLUP_HEADER_BYTES + dropCount * ROLLUP_SLOT_BYTES);
      await handle.write(buf, 0, keepBytes, ROLLUP_HEADER_BYTES);
      head.baseSlotId = keepFromSlotId;
      head.slotCount = keepCount;
      const newByteSize = ROLLUP_HEADER_BYTES + keepBytes;
      this._byteSize += newByteSize - head.byteSize;
      head.byteSize = newByteSize;
      await this.writeChunkHeader(handle, head.baseSlotId, head.slotCount);
      await handle.truncate(newByteSize);
    } finally {
      if (!isActive) {
        await handle.close();
      }
    }
    await this.writeManifest();
  }

  async close(): Promise<void> {
    if (this.activeDirtyForManifest) {
      await this.writeManifest();
    }
    if (this.activeHandle) {
      await this.activeHandle.close();
      this.activeHandle = null;
      this.activeChunkId = -1;
    }
  }
}
