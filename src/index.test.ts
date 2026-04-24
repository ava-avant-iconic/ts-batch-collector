import { BatchCollector } from './index';

describe('BatchCollector', () => {
  let flushed: number[][] = [];

  beforeEach(() => {
    flushed = [];
  });

  function createCollector(opts: { maxSize?: number; maxWaitMs?: number } = {}) {
    return new BatchCollector<number>({
      maxSize: opts.maxSize ?? 5,
      maxWaitMs: opts.maxWaitMs ?? 0,
      onFlush: async (batch) => {
        flushed.push([...batch]);
      },
    });
  }

  it('auto-flushes when maxSize is reached', async () => {
    const c = createCollector({ maxSize: 3 });
    c.add(1);
    c.add(2);
    c.add(3);
    // flush triggered at size 3
    expect(flushed.length).toBe(1);
    expect(flushed[0]).toEqual([1, 2, 3]);
    await c.close();
  });

  it('manual flush sends pending items', async () => {
    const c = createCollector();
    c.add(10);
    c.add(20);
    expect(c.pending).toBe(2);
    await c.flush();
    expect(flushed.length).toBe(1);
    expect(flushed[0]).toEqual([10, 20]);
    expect(c.pending).toBe(0);
    await c.close();
  });

  it('addMany adds all items', async () => {
    const c = createCollector({ maxSize: 10 });
    c.addMany([1, 2, 3, 4]);
    expect(c.pending).toBe(4);
    await c.flush();
    expect(flushed[0]).toEqual([1, 2, 3, 4]);
    await c.close();
  });

  it('flush on empty buffer is a no-op', async () => {
    const c = createCollector();
    await c.flush();
    expect(flushed.length).toBe(0);
    await c.close();
  });

  it('tracks stats correctly', async () => {
    const c = createCollector({ maxSize: 2 });
    c.add(1);
    c.add(2); // flushes
    c.add(3);
    const stats = c.getStats();
    expect(stats.totalAdded).toBe(3);
    expect(stats.totalBatches).toBe(1);
    expect(stats.totalFlushed).toBe(2);
    expect(stats.pendingSize).toBe(1);
    await c.close();
  });

  it('throws when adding to a closed collector', async () => {
    const c = createCollector();
    await c.close();
    expect(() => c.add(1)).toThrow('BatchCollector is closed');
  });

  it('isOpen reflects closed state', async () => {
    const c = createCollector();
    expect(c.isOpen).toBe(true);
    await c.close();
    expect(c.isOpen).toBe(false);
  });

  it('calls onError on flush failure', async () => {
    const errors: Error[] = [];
    const c = new BatchCollector<number>({
      maxSize: 2,
      maxWaitMs: 0,
      onFlush: async () => {
        throw new Error('db down');
      },
      onError: (err) => {
        errors.push(err);
      },
    });
    c.add(1);
    c.add(2); // triggers flush → error
    // Allow async error handling
    await new Promise((r) => setTimeout(r, 10));
    expect(errors.length).toBe(1);
    expect(errors[0].message).toBe('db down');
    await c.close();
  });

  it('custom shouldFlush triggers early flush', async () => {
    const c = new BatchCollector<number>({
      maxSize: 100,
      maxWaitMs: 0,
      shouldFlush: (_batch, item) => item < 0, // sentinel value
      onFlush: async (batch) => {
        flushed.push([...batch]);
      },
    });
    c.add(1);
    c.add(2);
    c.add(-1); // triggers flush
    expect(flushed.length).toBe(1);
    expect(flushed[0]).toEqual([1, 2, -1]);
    await c.close();
  });

  it('throws if onFlush is missing', () => {
    expect(
      () =>
        new BatchCollector({
          maxWaitMs: 0,
          // @ts-expect-error — testing runtime guard
          onFlush: undefined,
        })
    ).toThrow('requires an onFlush callback');
  });

  it('auto-flushes on timer (maxWaitMs)', async () => {
    const c = new BatchCollector<number>({
      maxSize: 1000,
      maxWaitMs: 50,
      onFlush: async (batch) => {
        flushed.push([...batch]);
      },
    });
    c.add(42);
    expect(flushed.length).toBe(0);
    // Wait for timer to fire
    await new Promise((r) => setTimeout(r, 120));
    expect(flushed.length).toBe(1);
    expect(flushed[0]).toEqual([42]);
    await c.close();
  });

  it('resets timer on each add', async () => {
    const c = new BatchCollector<number>({
      maxSize: 1000,
      maxWaitMs: 80,
      onFlush: async (batch) => {
        flushed.push([...batch]);
      },
    });
    c.add(1);
    // Add another item before timer fires → timer resets
    await new Promise((r) => setTimeout(r, 50));
    c.add(2);
    // At 50ms + 50ms = 100ms, no flush yet because timer was reset
    await new Promise((r) => setTimeout(r, 40));
    expect(flushed.length).toBe(0);
    // Wait for full timer duration after last add
    await new Promise((r) => setTimeout(r, 50));
    expect(flushed.length).toBe(1);
    expect(flushed[0]).toEqual([1, 2]);
    await c.close();
  });

  it('close flushes remaining items', async () => {
    const c = createCollector({ maxSize: 100 });
    c.add(1);
    c.add(2);
    c.add(3);
    expect(c.pending).toBe(3);
    await c.close();
    expect(flushed.length).toBe(1);
    expect(flushed[0]).toEqual([1, 2, 3]);
  });
});
