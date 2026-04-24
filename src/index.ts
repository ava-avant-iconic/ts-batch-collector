// ── Types ──────────────────────────────────────────────────────────────────────

/** Configuration options for BatchCollector */
export interface BatchCollectorOptions<T> {
  /** Maximum items per batch before auto-flush (default: 100) */
  maxSize?: number;
  /** Maximum time in ms before auto-flush (default: 1000). Set to 0 to disable. */
  maxWaitMs?: number;
  /** Custom flush trigger: called after each add; return true to flush now */
  shouldFlush?: (batch: T[], item: T) => boolean;
  /** Callback invoked when items are flushed */
  onFlush: (batch: T[]) => void | Promise<void>;
  /** Callback invoked on flush errors */
  onError?: (error: Error, batch: T[]) => void;
}

/** Statistics about the collector's lifecycle */
export interface BatchCollectorStats {
  /** Total items added */
  totalAdded: number;
  /** Total batches flushed */
  totalBatches: number;
  /** Total items flushed */
  totalFlushed: number;
  /** Current pending batch size */
  pendingSize: number;
}

// ── Implementation ────────────────────────────────────────────────────────────

/**
 * Smart typed batch collector that groups items by size, time window,
 * or custom triggers before flushing them via a callback.
 *
 * @example
 * ```ts
 * const collector = new BatchCollector<string>({
 *   maxSize: 50,
 *   maxWaitMs: 5000,
 *   onFlush: async (batch) => { await db.insert(batch); },
 * });
 *
 * collector.add("item-1");
 * collector.add("item-2");
 * // ...auto-flushes after 50 items or 5 seconds
 *
 * await collector.flush(); // manual flush
 * await collector.close(); // flush remaining + stop timer
 * ```
 */
export class BatchCollector<T> {
  private readonly maxSize: number;
  private readonly maxWaitMs: number;
  private readonly shouldFlush: ((batch: T[], item: T) => boolean) | undefined;
  private readonly onFlush: (batch: T[]) => void | Promise<void>;
  private readonly onError: ((error: Error, batch: T[]) => void) | undefined;

  private buffer: T[] = [];
  private timer: ReturnType<typeof setTimeout> | null = null;
  private closed = false;

  private stats: BatchCollectorStats = {
    totalAdded: 0,
    totalBatches: 0,
    totalFlushed: 0,
    pendingSize: 0,
  };

  constructor(options: BatchCollectorOptions<T>) {
    if (!options.onFlush || typeof options.onFlush !== 'function') {
      throw new Error('BatchCollector requires an onFlush callback');
    }
    this.maxSize = options.maxSize ?? 100;
    this.maxWaitMs = options.maxWaitMs ?? 1000;
    this.shouldFlush = options.shouldFlush;
    this.onFlush = options.onFlush;
    this.onError = options.onError;
  }

  /** Add a single item to the pending batch */
  add(item: T): void {
    this.assertOpen();
    this.buffer.push(item);
    this.stats.totalAdded++;
    this.stats.pendingSize = this.buffer.length;

    if (this.buffer.length >= this.maxSize) {
      void this.flush();
      return;
    }

    if (this.shouldFlush && this.shouldFlush([...this.buffer], item)) {
      void this.flush();
      return;
    }

    this.resetTimer();
  }

  /** Add multiple items at once */
  addMany(items: readonly T[]): void {
    for (const item of items) {
      this.add(item);
    }
  }

  /** Manually flush the current batch */
  async flush(): Promise<void> {
    this.clearTimer();

    if (this.buffer.length === 0) return;

    const batch = this.buffer;
    this.buffer = [];
    this.stats.pendingSize = 0;
    this.stats.totalBatches++;
    this.stats.totalFlushed += batch.length;

    try {
      await this.onFlush(batch);
    } catch (err) {
      const error = err instanceof Error ? err : new Error(String(err));
      if (this.onError) {
        this.onError(error, batch);
      }
    }
  }

  /** Flush remaining items and stop the timer. Collector cannot be reused. */
  async close(): Promise<void> {
    this.closed = true;
    this.clearTimer();
    await this.flush();
  }

  /** Get current statistics */
  getStats(): Readonly<BatchCollectorStats> {
    return { ...this.stats, pendingSize: this.buffer.length };
  }

  /** Number of items currently pending */
  get pending(): number {
    return this.buffer.length;
  }

  /** Whether the collector is still open */
  get isOpen(): boolean {
    return !this.closed;
  }

  // ── Private helpers ──

  private assertOpen(): void {
    if (this.closed) {
      throw new Error('BatchCollector is closed and cannot accept new items');
    }
  }

  private resetTimer(): void {
    if (this.maxWaitMs <= 0) return;
    this.clearTimer();
    this.timer = setTimeout(() => {
      void this.flush();
    }, this.maxWaitMs);
  }

  private clearTimer(): void {
    if (this.timer !== null) {
      clearTimeout(this.timer);
      this.timer = null;
    }
  }
}
