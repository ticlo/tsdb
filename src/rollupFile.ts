import type {StorageBackend, StorageHandle} from './backend.ts';
import type {RollupTierStore} from './store.ts';
import type {RollupTier} from './types.ts';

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
  private readonly relPath: string;
  private readonly backend: StorageBackend;
  private handle: StorageHandle | null = null;

  baseSlotId = 0;
  slotCount = 0;
  hasData = false;

  private readonly headerBuf = new ArrayBuffer(ROLLUP_HEADER_BYTES);
  private readonly headerU8 = new Uint8Array(this.headerBuf);
  private readonly headerView = new DataView(this.headerBuf);

  constructor(backend: StorageBackend, relPath: string, tier: RollupTier) {
    this.backend = backend;
    this.relPath = relPath;
    this.tier = tier;
  }

  get endSlotId(): number {
    return this.baseSlotId + this.slotCount;
  }

  async open(): Promise<void> {
    if (this.handle) return;
    this.handle = await this.backend.open(this.relPath);
    const fileSize = await this.handle.size();
    if (fileSize < ROLLUP_HEADER_BYTES) {
      this.baseSlotId = 0;
      this.slotCount = 0;
      this.hasData = false;
      await this.writeHeader();
      return;
    }
    const readBytes = await this.handle.read(this.headerU8, 0, ROLLUP_HEADER_BYTES, 0);
    if (readBytes < ROLLUP_HEADER_BYTES || this.headerView.getUint32(0, true) !== MAGIC) {
      throw new Error(`Corrupt rollup file header: ${this.relPath}`);
    }
    const version = this.headerView.getUint16(4, true);
    const tierCode = this.headerView.getUint16(6, true);
    if (version !== VERSION || tierCode !== TIER_CODE[this.tier]) {
      throw new Error(`Incompatible rollup file header: ${this.relPath}`);
    }
    this.baseSlotId = this.headerView.getFloat64(16, true);
    this.slotCount = this.headerView.getFloat64(24, true);
    const maxSlotsFromSize = Math.floor((fileSize - ROLLUP_HEADER_BYTES) / ROLLUP_SLOT_BYTES);
    if (this.slotCount > maxSlotsFromSize) {
      this.slotCount = maxSlotsFromSize;
    }
    this.hasData = this.slotCount > 0;
  }

  private async writeHeader(): Promise<void> {
    this.headerU8.fill(0);
    this.headerView.setUint32(0, MAGIC, true);
    this.headerView.setUint16(4, VERSION, true);
    this.headerView.setUint16(6, TIER_CODE[this.tier], true);
    this.headerView.setUint32(8, ROLLUP_SLOT_BYTES, true);
    this.headerView.setFloat64(16, this.baseSlotId, true);
    this.headerView.setFloat64(24, this.slotCount, true);
    await this.handle!.write(this.headerU8, 0, ROLLUP_HEADER_BYTES, 0);
  }

  async readLastSlot(): Promise<{slotId: number; data: Float64Array} | null> {
    if (!this.handle) await this.open();
    if (!this.hasData || this.slotCount <= 0) return null;
    const lastSlotId = this.baseSlotId + this.slotCount - 1;
    const res = await this.readSlotRange(lastSlotId, lastSlotId);
    if (res.count === 0) return null;
    return {slotId: lastSlotId, data: res.data};
  }

  async writeSlots(startSlotId: number, data: Float64Array, numSlots: number): Promise<void> {
    if (numSlots <= 0) return;
    if (!this.handle) await this.open();

    if (!this.hasData) {
      this.baseSlotId = startSlotId;
      this.slotCount = 0;
      this.hasData = true;
    } else if (startSlotId < this.baseSlotId) {
      // Shift existing slots forward if an older slot is written (unlikely in real-time mode, safe fallback).
      const prependCount = this.baseSlotId - startSlotId;
      const existingBytes = this.slotCount * ROLLUP_SLOT_BYTES;
      if (existingBytes > 0) {
        const existingBuf = new Uint8Array(new ArrayBuffer(existingBytes));
        await this.handle!.read(existingBuf, 0, existingBytes, ROLLUP_HEADER_BYTES);
        await this.handle!.write(existingBuf, 0, existingBytes, ROLLUP_HEADER_BYTES + prependCount * ROLLUP_SLOT_BYTES);
      }
      if (prependCount > numSlots) {
        const gap = makeGapSlotsBuffer(prependCount - numSlots);
        await this.writeAlignedFloats(ROLLUP_HEADER_BYTES + numSlots * ROLLUP_SLOT_BYTES, gap, prependCount - numSlots);
      }
      this.baseSlotId = startSlotId;
      this.slotCount += prependCount;
    } else if (startSlotId > this.endSlotId) {
      // Fill missed slots between endSlotId and startSlotId with interruption (NaN) markers.
      const gapCount = startSlotId - this.endSlotId;
      const chunkSlots = Math.min(gapCount, 4096);
      const gapChunk = makeGapSlotsBuffer(chunkSlots);
      let cursor = this.endSlotId;
      let remaining = gapCount;
      while (remaining > 0) {
        const batch = Math.min(remaining, chunkSlots);
        const offset = ROLLUP_HEADER_BYTES + (cursor - this.baseSlotId) * ROLLUP_SLOT_BYTES;
        await this.writeAlignedFloats(offset, gapChunk, batch);
        cursor += batch;
        remaining -= batch;
      }
      this.slotCount = startSlotId - this.baseSlotId;
    }

    const writeOffset = ROLLUP_HEADER_BYTES + (startSlotId - this.baseSlotId) * ROLLUP_SLOT_BYTES;
    await this.writeAlignedFloats(writeOffset, data, numSlots);
    const newEnd = startSlotId + numSlots;
    if (newEnd > this.endSlotId) {
      this.slotCount = newEnd - this.baseSlotId;
    }
    await this.writeHeader();
  }

  private async writeAlignedFloats(position: number, data: Float64Array, numSlots: number): Promise<void> {
    const byteLen = numSlots * ROLLUP_SLOT_BYTES;
    if (IS_LITTLE_ENDIAN) {
      const bytes = new Uint8Array(data.buffer, data.byteOffset, byteLen);
      await this.handle!.write(bytes, 0, byteLen, position);
      return;
    }
    const scratch = new ArrayBuffer(byteLen);
    const dv = new DataView(scratch);
    const floats = numSlots * ROLLUP_SLOT_FLOATS;
    for (let i = 0; i < floats; ++i) {
      dv.setFloat64(i * 8, data[i], true);
    }
    await this.handle!.write(new Uint8Array(scratch), 0, byteLen, position);
  }

  async readSlotRange(
    fromSlotId: number,
    toSlotIdInclusive: number
  ): Promise<{firstSlotId: number; data: Float64Array; count: number}> {
    if (!this.handle) await this.open();
    if (!this.hasData || this.slotCount <= 0 || toSlotIdInclusive < this.baseSlotId || fromSlotId >= this.endSlotId) {
      return {firstSlotId: 0, data: new Float64Array(0), count: 0};
    }
    const clampedFrom = Math.max(fromSlotId, this.baseSlotId);
    const clampedTo = Math.min(toSlotIdInclusive, this.endSlotId - 1);
    const count = clampedTo - clampedFrom + 1;
    if (count <= 0) {
      return {firstSlotId: 0, data: new Float64Array(0), count: 0};
    }
    const byteLen = count * ROLLUP_SLOT_BYTES;
    const buf = new ArrayBuffer(byteLen);
    const u8 = new Uint8Array(buf);
    const offset = ROLLUP_HEADER_BYTES + (clampedFrom - this.baseSlotId) * ROLLUP_SLOT_BYTES;
    const bytesRead = await this.handle!.read(u8, 0, byteLen, offset);
    const actualCount = Math.floor(bytesRead / ROLLUP_SLOT_BYTES);
    if (IS_LITTLE_ENDIAN) {
      return {
        firstSlotId: clampedFrom,
        data: new Float64Array(buf, 0, actualCount * ROLLUP_SLOT_FLOATS),
        count: actualCount,
      };
    }
    const dv = new DataView(buf);
    const out = new Float64Array(new ArrayBuffer(actualCount * ROLLUP_SLOT_BYTES));
    const floats = actualCount * ROLLUP_SLOT_FLOATS;
    for (let i = 0; i < floats; ++i) {
      out[i] = dv.getFloat64(i * 8, true);
    }
    return {firstSlotId: clampedFrom, data: out, count: actualCount};
  }

  async compact(keepFromSlotId: number): Promise<void> {
    if (!this.handle) await this.open();
    if (!this.hasData || keepFromSlotId <= this.baseSlotId) return;
    if (keepFromSlotId >= this.endSlotId) {
      this.baseSlotId = 0;
      this.slotCount = 0;
      this.hasData = false;
      await this.writeHeader();
      await this.handle!.truncate(ROLLUP_HEADER_BYTES);
      return;
    }
    const dropCount = keepFromSlotId - this.baseSlotId;
    const keepCount = this.slotCount - dropCount;
    const keepBytes = keepCount * ROLLUP_SLOT_BYTES;
    const buf = new Uint8Array(new ArrayBuffer(keepBytes));
    await this.handle!.read(buf, 0, keepBytes, ROLLUP_HEADER_BYTES + dropCount * ROLLUP_SLOT_BYTES);
    await this.handle!.write(buf, 0, keepBytes, ROLLUP_HEADER_BYTES);
    this.baseSlotId = keepFromSlotId;
    this.slotCount = keepCount;
    await this.writeHeader();
    await this.handle!.truncate(ROLLUP_HEADER_BYTES + keepBytes);
  }

  async close(): Promise<void> {
    if (this.handle) {
      await this.handle.close();
      this.handle = null;
    }
  }
}
