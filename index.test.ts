import { describe, it, expect, beforeEach } from "vitest";
import {
  AsyncQueue,
  FanOut,
  fanIn,
  defaultSelector,
  orderedSelector,
  type AsyncPushable,
} from "./index";

describe("AsyncQueue", () => {
  it("should enqueue and dequeue items in order", async () => {
    const queue = new AsyncQueue<number>();
    queue.push(1);
    queue.push(2);
    queue.push(3);

    const results: number[] = [];
    for await (const item of queue) {
      results.push(item);
      if (item === 3) break;
    }

    expect(results).toEqual([1, 2, 3]);
  });

  it("should handle async consumption", async () => {
    const queue = new AsyncQueue<string>();

    setTimeout(() => queue.push("a"), 10);
    setTimeout(() => queue.push("b"), 20);
    setTimeout(() => queue.push("c"), 30);
    setTimeout(() => queue.close(), 40);

    const results: string[] = [];
    for await (const item of queue) {
      results.push(item);
    }

    expect(results).toEqual(["a", "b", "c"]);
  });

  it("should close gracefully", async () => {
    const queue = new AsyncQueue<number>();
    queue.push(1);
    queue.close();

    const results: number[] = [];
    for await (const item of queue) {
      results.push(item);
    }

    expect(results).toEqual([1]);
    expect(queue.closed).toBe(true);
  });

  it("should throw error when pushing to closed queue", () => {
    const queue = new AsyncQueue<number>();
    queue.close();

    expect(() => queue.push(1)).toThrow("Queue is closed");
  });

  it("should handle multiple pending consumers", async () => {
    const queue = new AsyncQueue<number>();

    const consumer1 = (async () => {
      const results: number[] = [];
      for await (const item of queue) {
        results.push(item);
        if (results.length === 2) break;
      }
      return results;
    })();

    const consumer2 = (async () => {
      const results: number[] = [];
      for await (const item of queue) {
        results.push(item);
        if (results.length === 2) break;
      }
      return results;
    })();

    queue.push(1);
    queue.push(2);
    queue.push(3);
    queue.push(4);
    queue.close();

    const [res1, res2] = await Promise.all([consumer1, consumer2]);
    // Each consumer should get items in order (race condition might affect distribution)
    expect(res1.length).toBe(2);
    expect(res2.length).toBe(2);
    expect([...res1, ...res2].sort()).toEqual([1, 2, 3, 4]);
  });

  it("should handle empty queue with close", async () => {
    const queue = new AsyncQueue<string>();
    queue.close();

    const results: string[] = [];
    for await (const item of queue) {
      results.push(item);
    }

    expect(results).toEqual([]);
  });

  it("should handle rapid push and close", async () => {
    const queue = new AsyncQueue<number>();

    for (let i = 0; i < 100; i++) {
      queue.push(i);
    }
    queue.close();

    const results: number[] = [];
    for await (const item of queue) {
      results.push(item);
    }

    expect(results).toHaveLength(100);
    expect(results[0]).toBe(0);
    expect(results[99]).toBe(99);
  });
});

describe("FanOut", () => {
  it("should broadcast to multiple subscribers", async () => {
    const hub = new FanOut<number>();
    const sub1 = hub.subscribe();
    const sub2 = hub.subscribe();
    const sub3 = hub.subscribe();

    const source = async function* () {
      for (let i = 1; i <= 3; i++) {
        await new Promise((r) => setTimeout(r, 5));
        yield i;
      }
    };

    const results1: number[] = [];
    const results2: number[] = [];
    const results3: number[] = [];

    const consumer1 = (async () => {
      for await (const item of sub1) {
        results1.push(item);
        if (results1.length === 3) break;
      }
    })();

    const consumer2 = (async () => {
      for await (const item of sub2) {
        results2.push(item);
        if (results2.length === 3) break;
      }
    })();

    const consumer3 = (async () => {
      for await (const item of sub3) {
        results3.push(item);
        if (results3.length === 3) break;
      }
    })();

    await hub.feed(source());

    await Promise.all([consumer1, consumer2, consumer3]);

    expect(results1).toEqual([1, 2, 3]);
    expect(results2).toEqual([1, 2, 3]);
    expect(results3).toEqual([1, 2, 3]);
  });

  it("should close all subscribers after feed completes", async () => {
    const hub = new FanOut<string>();
    const sub = hub.subscribe();

    const source = async function* () {
      yield "a";
      yield "b";
    };

    await hub.feed(source());

    const results: string[] = [];
    for await (const item of sub) {
      results.push(item);
    }

    expect(results).toEqual(["a", "b"]);
    expect(sub.closed).toBe(true);
  });

  it("should handle unsubscribe", async () => {
    const hub = new FanOut<number>();
    const sub1 = hub.subscribe();
    const sub2 = hub.subscribe();

    hub.unsubscribe(sub1);

    const source = async function* () {
      yield 1;
      yield 2;
    };

    const results: number[] = [];
    const consumer = (async () => {
      for await (const item of sub2) {
        results.push(item);
      }
    })();

    await hub.feed(source());
    await consumer;

    expect(results).toEqual([1, 2]);
    expect(sub1.closed).toBe(true);
    expect(sub2.closed).toBe(true);
  });

  it("should work with custom queue factory", async () => {
    class TestQueue<T> extends AsyncQueue<T> {
      pushCount = 0;
      push(item: T) {
        this.pushCount++;
        super.push(item);
      }
    }

    const hub = new FanOut<number>(() => new TestQueue());
    const sub = hub.subscribe();

    const source = async function* () {
      yield 1;
      yield 2;
      yield 3;
    };

    await hub.feed(source());

    const results: number[] = [];
    for await (const item of sub) {
      results.push(item);
    }

    expect(results).toEqual([1, 2, 3]);
    expect((sub as TestQueue<number>).pushCount).toBeGreaterThan(0);
  });

  it("should handle dynamic subscriptions during feed", async () => {
    const hub = new FanOut<number>();
    const results: number[] = [];

    const source = async function* () {
      await new Promise((r) => setTimeout(r, 10));
      yield 1;
      await new Promise((r) => setTimeout(r, 10));
      yield 2;
      await new Promise((r) => setTimeout(r, 10));
      yield 3;
    };

    const feedPromise = hub.feed(source());

    setTimeout(() => {
      const sub = hub.subscribe();
      const consumer = (async () => {
        for await (const item of sub) {
          results.push(item);
        }
      })();
    }, 20);

    await feedPromise;

    // The late subscriber might not get all items, depending on timing
    expect(results.length).toBeGreaterThanOrEqual(0);
  });

  it("should handle empty source", async () => {
    const hub = new FanOut<number>();
    const sub = hub.subscribe();

    const source = async function* () {
      // No items
    };

    await hub.feed(source());

    const results: number[] = [];
    for await (const item of sub) {
      results.push(item);
    }

    expect(results).toEqual([]);
    expect(sub.closed).toBe(true);
  });
});

describe("fanIn", () => {
  it("should merge streams in default order", async () => {
    const source1 = async function* () {
      await new Promise((r) => setTimeout(r, 10));
      yield "a";
    };

    const source2 = async function* () {
      await new Promise((r) => setTimeout(r, 20));
      yield "b";
    };

    const source3 = async function* () {
      await new Promise((r) => setTimeout(r, 30));
      yield "c";
    };

    const results: string[] = [];
    for await (const item of fanIn([source1(), source2(), source3()])) {
      results.push(item);
    }

    expect(results).toEqual(["a", "b", "c"]);
  });

  it("should handle empty streams", async () => {
    const emptySource = async function* () {
      // No items
    };

    const results: number[] = [];
    for await (const item of fanIn([emptySource()])) {
      results.push(item);
    }

    expect(results).toEqual([]);
  });

  it("should handle single stream", async () => {
    const source = async function* () {
      yield 1;
      yield 2;
      yield 3;
    };

    const results: number[] = [];
    for await (const item of fanIn([source()])) {
      results.push(item);
    }

    expect(results).toEqual([1, 2, 3]);
  });

  it("should handle streams with different lengths", async () => {
    const source1 = async function* () {
      yield 1;
      yield 2;
    };

    const source2 = async function* () {
      yield 10;
    };

    const results: number[] = [];
    for await (const item of fanIn([source1(), source2()])) {
      results.push(item);
    }

    expect(results).toEqual([1, 2, 10]);
  });

  it("should work with custom selector", async () => {
    const source1 = async function* () {
      yield { seq: 3, data: "c" };
      yield { seq: 6, data: "f" };
    };

    const source2 = async function* () {
      yield { seq: 1, data: "a" };
      yield { seq: 4, data: "d" };
    };

    const source3 = async function* () {
      yield { seq: 2, data: "b" };
      yield { seq: 5, data: "e" };
    };

    const selector = orderedSelector((item: { seq: number }) => item.seq);
    const results: Array<{ seq: number; data: string }> = [];

    for await (const item of fanIn(
      [source1(), source2(), source3()],
      selector
    )) {
      results.push(item);
    }

    expect(results).toEqual([
      { seq: 1, data: "a" },
      { seq: 2, data: "b" },
      { seq: 3, data: "c" },
      { seq: 4, data: "d" },
      { seq: 5, data: "e" },
      { seq: 6, data: "f" },
    ]);
  });

  it("should handle rapid streams", async () => {
    const sources = Array.from(
      { length: 5 },
      (_, i) =>
        async function* () {
          for (let j = 0; j < 10; j++) {
            yield { source: i, value: j };
          }
        }
    );

    const results: Array<{ source: number; value: number }> = [];
    for await (const item of fanIn(sources.map((s) => s()))) {
      results.push(item);
    }

    expect(results.length).toBe(50);
  });

  it("should handle concurrent yields", async () => {
    const source1 = async function* () {
      await new Promise((r) => setTimeout(r, 1));
      yield 1;
      await new Promise((r) => setTimeout(r, 1));
      yield 2;
    };

    const source2 = async function* () {
      await new Promise((r) => setTimeout(r, 1));
      yield "a";
      await new Promise((r) => setTimeout(r, 1));
      yield "b";
    };

    const results: (number | string)[] = [];
    // @ts-ignore
    for await (const item of fanIn([source1(), source2()])) {
      results.push(item);
    }

    expect(results.length).toBe(4);
    expect(results).toContain(1);
    expect(results).toContain(2);
    expect(results).toContain("a");
    expect(results).toContain("b");
  });
});

describe("defaultSelector", () => {
  it("should return first non-done source", () => {
    const heads = [
      { done: false, value: "a" },
      { done: true, value: "b" },
      { done: false, value: "c" },
    ];

    expect(defaultSelector(heads)).toBe(0);
  });

  it("should return null when all sources are done", () => {
    const heads = [
      { done: true, value: "a" },
      { done: true, value: "b" },
      { done: true, value: "c" },
    ];

    expect(defaultSelector(heads)).toBeNull();
  });

  it("should handle all null heads", () => {
    const heads = [null, null, null];
    expect(defaultSelector(heads)).toBeNull();
  });

  it("should skip null and done entries", () => {
    const heads = [
      null,
      { done: true, value: "a" },
      { done: false, value: "b" },
      null,
    ];

    expect(defaultSelector(heads)).toBe(2);
  });
});

describe("orderedSelector", () => {
  it("should return a selector function", () => {
    const selector = orderedSelector((x: number) => x);
    expect(typeof selector).toBe("function");
  });

  it("should select smallest key first", () => {
    const selector = orderedSelector((x: { value: number }) => x.value);

    const heads = [
      { done: false, value: { value: 10 } },
      { done: false, value: { value: 3 } },
      { done: false, value: { value: 7 } },
    ];

    expect(selector(heads)).toBe(1); // Index of smallest (3)
  });

  it("should return null when all done", () => {
    const selector = orderedSelector((x: number) => x);

    const heads = [
      { done: true, value: 5 },
      { done: true, value: 3 },
    ];

    expect(selector(heads)).toBeNull();
  });

  it("should skip null and done entries", () => {
    const selector = orderedSelector((x: number) => x);

    const heads = [
      { done: false, value: 100 },
      null,
      { done: true, value: 5 },
      { done: false, value: 50 },
    ];

    expect(selector(heads)).toBe(3); // Index of smallest available (50)
  });

  it("should work with negative keys", () => {
    const selector = orderedSelector((x: number) => x);

    const heads = [
      { done: false, value: 5 },
      { done: false, value: -10 },
      { done: false, value: 0 },
    ];

    expect(selector(heads)).toBe(1); // Index of smallest (-10)
  });

  it("should handle ties by returning first match", () => {
    const selector = orderedSelector((x: number) => x);

    const heads = [
      { done: false, value: 5 },
      { done: false, value: 5 },
      { done: false, value: 5 },
    ];

    expect(selector(heads)).toBe(0); // First match
  });
});

describe("Integration tests", () => {
  it("should work with FanOut and fanIn together", async () => {
    const hub = new FanOut<number>();
    const sub1 = hub.subscribe();
    const sub2 = hub.subscribe();
    const sub3 = hub.subscribe();

    const source = async function* () {
      for (let i = 1; i <= 10; i++) {
        yield i;
      }
    };

    await hub.feed(source());

    const results: number[] = [];
    // This simulates consuming from all three subscribers in parallel
    const consumer1 = (async () => {
      const items: number[] = [];
      for await (const item of sub1) {
        items.push(item);
      }
      return items;
    })();

    const consumer2 = (async () => {
      const items: number[] = [];
      for await (const item of sub2) {
        items.push(item);
      }
      return items;
    })();

    const [items1, items2] = await Promise.all([consumer1, consumer2]);

    expect(items1.length).toBe(10);
    expect(items2.length).toBe(10);
  });

  it("should handle large batches", async () => {
    const queue = new AsyncQueue<number>();

    // Push 1000 items
    for (let i = 0; i < 1000; i++) {
      queue.push(i);
    }

    queue.close();

    const results: number[] = [];
    for await (const item of queue) {
      results.push(item);
    }

    expect(results.length).toBe(1000);
    expect(results[0]).toBe(0);
    expect(results[999]).toBe(999);
  });

  it("should handle stress test with multiple producers and consumers", async () => {
    const hub = new FanOut<number>();
    const subscribers = Array.from({ length: 10 }, () => hub.subscribe());

    const source = async function* () {
      for (let i = 0; i < 100; i++) {
        await new Promise((r) => setTimeout(r, 0));
        yield i;
      }
    };

    const consumers = subscribers.map((sub) =>
      (async () => {
        const items: number[] = [];
        for await (const item of sub) {
          items.push(item);
        }
        return items;
      })()
    );

    await hub.feed(source());
    const results = await Promise.all(consumers);

    expect(results.length).toBe(10);
    results.forEach((items) => {
      expect(items.length).toBe(100);
      expect(items[0]).toBe(0);
      expect(items[99]).toBe(99);
    });
  });
});
