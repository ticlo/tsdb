export class MemoryRingCache {
  readonly capacity: number;
  readonly maxAgeMs: number | undefined;
  private readonly ts: Float64Array;
  private readonly val: Float64Array;

  private head = 0;
  private count = 0;

  constructor(capacity: number, maxAgeMs?: number) {
    this.capacity = Math.max(1, capacity);
    this.maxAgeMs = maxAgeMs;
    this.ts = new Float64Array(this.capacity);
    this.val = new Float64Array(this.capacity);
  }

  get size(): number {
    return this.count;
  }

  push(tsMs: number, value: number): void {
    const writeIdx = (this.head + this.count) % this.capacity;
    if (this.count === this.capacity) {
      this.head = (this.head + 1) % this.capacity;
    } else {
      this.count++;
    }
    this.ts[writeIdx] = tsMs;
    this.val[writeIdx] = value;
    if (this.maxAgeMs !== undefined) {
      this.pruneBefore(tsMs - this.maxAgeMs);
    }
  }

  markGap(tsMs: number): void {
    this.push(tsMs, Number.NaN);
  }

  private pruneBefore(minTs: number): void {
    while (this.count > 0 && this.ts[this.head] < minTs) {
      this.head = (this.head + 1) % this.capacity;
      this.count--;
    }
  }

  getOldestTs(): number {
    if (this.count === 0) return Number.NaN;
    return this.ts[this.head];
  }

  getNewestTs(): number {
    if (this.count === 0) return Number.NaN;
    return this.ts[(this.head + this.count - 1) % this.capacity];
  }

  /**
   * Copy samples within [startMs, endMs] and optionally the latest sample strictly before startMs.
   * NaN markers represent explicit data interruptions.
   */
  copyRange(
    startMs: number,
    endMs: number
  ): {timestamps: Float64Array; values: Float64Array; length: number; priorValue: number} {
    if (this.count === 0) {
      return {timestamps: new Float64Array(0), values: new Float64Array(0), length: 0, priorValue: Number.NaN};
    }
    let priorValue = Number.NaN;
    let firstIdx = -1;
    let lastIdx = -1;

    for (let i = 0; i < this.count; ++i) {
      const idx = (this.head + i) % this.capacity;
      const t = this.ts[idx];
      if (t < startMs) {
        priorValue = this.val[idx];
      } else if (t <= endMs) {
        if (firstIdx < 0) firstIdx = i;
        lastIdx = i;
      } else {
        break;
      }
    }

    if (firstIdx < 0) {
      return {timestamps: new Float64Array(0), values: new Float64Array(0), length: 0, priorValue};
    }

    const len = lastIdx - firstIdx + 1;
    const timestamps = new Float64Array(len);
    const values = new Float64Array(len);
    for (let i = 0; i < len; ++i) {
      const idx = (this.head + firstIdx + i) % this.capacity;
      timestamps[i] = this.ts[idx];
      values[i] = this.val[idx];
    }
    return {timestamps, values, length: len, priorValue};
  }
}
