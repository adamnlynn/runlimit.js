/**
 * Quick integration test for runlimit.js
 * Tests core functionality without requiring actual Redis or LLM APIs
 */

import { describe, it, expect, beforeEach, afterEach, vi } from 'vitest';
import {
  RunLimit,
  PriorityQueue,
  Priority,
  QueueFullError,
  QueueTimeoutError,
  parseRateLimitError,
  throttleKeyToString,
} from '../src/index.js';
import type { ThrottleKey, RunLimitConfig, Provider } from '../src/index.js';

// Mock Redis for testing without actual Redis server
const createMockRedis = () => {
  const store = new Map<string, string>();
  const subscribers = new Map<string, Set<(message: string) => void>>();

  return {
    get: vi.fn(async (key: string) => store.get(key) ?? null),
    set: vi.fn(async (key: string, value: string) => {
      store.set(key, value);
      return 'OK';
    }),
    del: vi.fn(async (key: string) => {
      store.delete(key);
      return 1;
    }),
    eval: vi.fn(async () => 1), // Lua script mock
    scan: vi.fn(async () => ['0', []]),
    publish: vi.fn(async (channel: string, message: string) => {
      const subs = subscribers.get(channel);
      if (subs) {
        subs.forEach((cb) => cb(message));
      }
      return subs?.size ?? 0;
    }),
    subscribe: vi.fn(async () => {}),
    on: vi.fn(),
    duplicate: vi.fn(() => createMockRedis()),
    quit: vi.fn(async () => 'OK'),
    disconnect: vi.fn(),
    status: 'ready',
    _store: store,
  };
};

describe('PriorityQueue', () => {
  let queue: PriorityQueue;

  beforeEach(() => {
    queue = new PriorityQueue({
      maxQueueSize: 100,
      maxQueueSizePerKey: 10,
      defaultTimeoutMs: 60000, // Long timeout to avoid interference
    });
  });

  it('should enqueue and track requests', async () => {
    const key: ThrottleKey = { provider: 'openai', model: 'gpt-4', endpoint: 'chat' };

    // Enqueue a request (it won't resolve until we process it)
    const promise = queue.enqueue(
      key,
      async () => 'result',
      Priority.NORMAL,
      3
    );

    expect(queue.getTotalDepth()).toBe(1);
    expect(queue.getDepth(key)).toBe(1);

    // Dequeue and execute
    const request = queue.dequeue(key);
    expect(request).toBeDefined();
    expect(request!.priority).toBe(Priority.NORMAL);

    // Execute and resolve
    const result = await request!.execute();
    request!.resolve(result);

    expect(await promise).toBe('result');
    expect(queue.getTotalDepth()).toBe(0);
  });

  it('should respect priority ordering', () => {
    const key: ThrottleKey = { provider: 'openai', model: 'gpt-4', endpoint: 'chat' };

    // Enqueue in different priorities - we'll just check the dequeue order, not await the promises
    queue.enqueue(key, async () => 'low', Priority.LOW, 1).catch(() => {});
    queue.enqueue(key, async () => 'critical', Priority.CRITICAL, 1).catch(() => {});
    queue.enqueue(key, async () => 'normal', Priority.NORMAL, 1).catch(() => {});
    queue.enqueue(key, async () => 'high', Priority.HIGH, 1).catch(() => {});

    expect(queue.getDepth(key)).toBe(4);

    // Should dequeue in priority order: CRITICAL > HIGH > NORMAL > LOW
    const r1 = queue.dequeue(key);
    expect(r1!.priority).toBe(Priority.CRITICAL);

    const r2 = queue.dequeue(key);
    expect(r2!.priority).toBe(Priority.HIGH);

    const r3 = queue.dequeue(key);
    expect(r3!.priority).toBe(Priority.NORMAL);

    const r4 = queue.dequeue(key);
    expect(r4!.priority).toBe(Priority.LOW);

    // Resolve all to prevent timeout warnings
    r1!.resolve('done');
    r2!.resolve('done');
    r3!.resolve('done');
    r4!.resolve('done');
  });

  it('should enforce queue size limits', () => {
    const key: ThrottleKey = { provider: 'openai', model: 'gpt-4', endpoint: 'chat' };

    // Fill up the per-key limit (10) - catch the promises to prevent warnings
    for (let i = 0; i < 10; i++) {
      queue.enqueue(key, async () => i, Priority.NORMAL, 1).catch(() => {});
    }

    expect(queue.getDepth(key)).toBe(10);

    // Next enqueue should throw QueueFullError
    expect(() => {
      queue.enqueue(key, async () => 'overflow', Priority.NORMAL, 1);
    }).toThrow(QueueFullError);

    // Clean up - dequeue and resolve all
    for (let i = 0; i < 10; i++) {
      const req = queue.dequeue(key);
      req?.resolve(i);
    }
  });

  it('should handle cancellation via remove', async () => {
    const key: ThrottleKey = { provider: 'openai', model: 'gpt-4', endpoint: 'chat' };

    const promise = queue.enqueue(
      key,
      async () => 'result',
      Priority.NORMAL,
      3
    );

    // Add catch handler before we remove it
    promise.catch(() => {});

    const request = queue.peek(key);
    expect(request).toBeDefined();

    // Cancel the request using remove()
    const removed = queue.remove(request!.id);
    expect(removed).toBe(true);
    expect(queue.getTotalDepth()).toBe(0);
  });

  it('should provide accurate statistics', () => {
    const key: ThrottleKey = { provider: 'gemini', model: 'gemini-pro', endpoint: 'generate' };

    queue.enqueue(key, async () => 1, Priority.NORMAL, 1).catch(() => {});
    queue.enqueue(key, async () => 2, Priority.HIGH, 1).catch(() => {});

    const stats = queue.getStats();
    expect(stats.totalEnqueued).toBe(2);

    const req = queue.dequeue(key);
    req?.resolve('done');
    
    const stats2 = queue.getStats();
    expect(stats2.totalDequeued).toBe(1);

    // Clean up remaining
    const req2 = queue.dequeue(key);
    req2?.resolve('done');
  });
});

describe('throttleKeyToString', () => {
  it('should create consistent key strings', () => {
    const key1: ThrottleKey = { provider: 'openai', model: 'gpt-4', endpoint: 'chat' };
    const key2: ThrottleKey = { provider: 'openai', model: 'gpt-4', endpoint: 'embeddings' };
    const key3: ThrottleKey = { provider: 'azure', model: 'gpt-35-turbo', endpoint: 'completions' };

    // Check format
    expect(throttleKeyToString(key1)).toBe('openai:gpt-4:chat');
    expect(throttleKeyToString(key2)).toBe('openai:gpt-4:embeddings');
    expect(throttleKeyToString(key3)).toBe('azure:gpt-35-turbo:completions');
  });

  it('should handle all providers', () => {
    const providers: Provider[] = ['openai', 'azure', 'gemini'];

    for (const provider of providers) {
      const key: ThrottleKey = { provider, model: 'test', endpoint: 'api' };
      const str = throttleKeyToString(key);
      expect(str).toContain(provider);
    }
  });
});

describe('parseRateLimitError', () => {
  it('should detect 429 status codes', () => {
    const error = { status: 429, message: 'Rate limited' };
    const info = parseRateLimitError(error, 'openai');

    expect(info.isRateLimited).toBe(true);
  });

  it('should parse retry-after headers', () => {
    const error = {
      status: 429,
      headers: { 'retry-after': '30' },
    };
    const info = parseRateLimitError(error, 'openai');

    expect(info.isRateLimited).toBe(true);
    expect(info.retryAfterSeconds).toBe(30);
  });

  it('should handle OpenAI specific errors', () => {
    const error = {
      status: 429,
      error: {
        type: 'rate_limit_exceeded',
        message: 'Rate limit reached. Please retry after 60 seconds.',
      },
    };
    const info = parseRateLimitError(error, 'openai');

    expect(info.isRateLimited).toBe(true);
  });

  it('should handle non-rate-limit errors', () => {
    const error = { status: 500, message: 'Internal error' };
    const info = parseRateLimitError(error, 'openai');

    expect(info.isRateLimited).toBe(false);
  });

  it('should handle null/undefined errors', () => {
    expect(parseRateLimitError(null).isRateLimited).toBe(false);
    expect(parseRateLimitError(undefined).isRateLimited).toBe(false);
  });
});

describe('Priority enum', () => {
  it('should have correct ordering values', () => {
    expect(Priority.LOW).toBeLessThan(Priority.NORMAL);
    expect(Priority.NORMAL).toBeLessThan(Priority.HIGH);
    expect(Priority.HIGH).toBeLessThan(Priority.CRITICAL);
  });
});

describe('Error classes', () => {
  it('QueueFullError should contain useful info', () => {
    const key: ThrottleKey = { provider: 'openai', model: 'gpt-4', endpoint: 'chat' };
    const error = new QueueFullError(key, 100, 100);

    expect(error.name).toBe('QueueFullError');
    expect(error.key).toEqual(key);
    expect(error.currentSize).toBe(100);
    expect(error.maxSize).toBe(100);
    expect(error.message).toContain('100/100');
  });

  it('QueueTimeoutError should contain useful info', () => {
    const key: ThrottleKey = { provider: 'openai', model: 'gpt-4', endpoint: 'chat' };
    const error = new QueueTimeoutError('req-123', key, 5000);

    expect(error.name).toBe('QueueTimeoutError');
    expect(error.requestId).toBe('req-123');
    expect(error.key).toEqual(key);
    expect(error.waitedMs).toBe(5000);
    expect(error.message).toContain('5000ms');
  });
});

// Export types work correctly
describe('Type exports', () => {
  it('should export all necessary types', () => {
    // These are compile-time checks - if this file compiles, types are exported correctly
    const key: ThrottleKey = { provider: 'openai', model: 'gpt-4', endpoint: 'chat' };
    const config: Partial<RunLimitConfig> = {
      defaultMaxRetries: 3,
    };

    expect(key.provider).toBe('openai');
    expect(config.defaultMaxRetries).toBe(3);
  });
});

console.log('✅ Integration tests defined successfully');
