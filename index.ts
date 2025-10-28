/**
 * Minimal, extensible async fan-out / fan-in primitives.
 * No dependencies. Works in Node and browser.
 */

export interface AsyncPushable<T> extends AsyncIterable<T> {
  push(item: T): void;
  close(): void;
  readonly closed: boolean;
}

export class AsyncQueue<T> implements AsyncPushable<T> {
  queue: T[] = [];
  resolvers: ((v: IteratorResult<T>) => void)[] = [];
  closed = false;

  push(item: T) {
    if (this.closed) throw new Error("Queue is closed");
    const r = this.resolvers.shift();
    if (r) r({ value: item, done: false });
    else this.queue.push(item);
  }

  close() {
    if (this.closed) return;
    this.closed = true;
    while (this.resolvers.length)
      this.resolvers.shift()?.({ done: true, value: undefined });
  }

  async *[Symbol.asyncIterator](): AsyncGenerator<T> {
    while (true) {
      if (this.queue.length) yield this.queue.shift()!;
      else if (this.closed) return;
      else {
        const next = await new Promise<IteratorResult<T>>((resolve) =>
          this.resolvers.push(resolve)
        );
        if (next.done) return;
        yield next.value;
      }
    }
  }
}

/**
 * FanOut - dispatches items from one async source to multiple subscribers.
 * Optionally accepts a custom queue factory.
 */
export class FanOut<T> {
  private subscribers: Set<AsyncPushable<T>> = new Set();
  constructor(
    private createQueue: () => AsyncPushable<T> = () => new AsyncQueue<T>()
  ) {}

  subscribe(): AsyncPushable<T> {
    const q = this.createQueue();
    this.subscribers.add(q);
    return q;
  }

  unsubscribe(q: AsyncPushable<T>) {
    q.close();
    this.subscribers.delete(q);
  }

  async feed(source: AsyncIterable<T>) {
    for await (const item of source) {
      for (const q of this.subscribers) q.push(item);
    }
    for (const q of this.subscribers) q.close();
  }
}

/**
 * FanIn - merges multiple async sources into one.
 * The merging strategy is pluggable via `selector`.
 */
export async function* fanIn<T>(
  sources: AsyncIterable<T>[],
  selector: (
    buffers: (IteratorResult<T> | null)[]
  ) => number | null = defaultSelector
): AsyncGenerator<T> {
  const iterators = sources.map((s) => s[Symbol.asyncIterator]());
  const heads: (IteratorResult<T> | null)[] = await Promise.all(
    iterators.map((it) => it.next())
  );

  while (true) {
    const nextIndex = selector(heads);
    if (nextIndex === null) break;

    const next = heads[nextIndex]!;
    yield next.value;
    heads[nextIndex] = await iterators[nextIndex].next();
  }
}

/**
 * Default selector: choose first non-done source in order.
 */
export function defaultSelector<T>(
  heads: (IteratorResult<T> | null)[]
): number | null {
  for (let i = 0; i < heads.length; i++) {
    if (heads[i] && !heads[i]!.done) return i;
  }
  return null;
}

/**
 * Ordered selector example (by timestamp or index)
 */
export function orderedSelector<T>(
  keyFn: (value: T) => number
): (heads: (IteratorResult<T> | null)[]) => number | null {
  return (heads) => {
    const available = heads
      .map((h, i) => (h && !h.done ? { i, key: keyFn(h.value) } : null))
      .filter(Boolean) as { i: number; key: number }[];
    if (!available.length) return null;
    available.sort((a, b) => a.key - b.key);
    return available[0].i;
  };
}
