/**
 * RunLimit unit tests with mocked Redis
 */

import { describe, it, expect, beforeEach, afterEach, vi } from 'vitest';
import { RunLimit, Priority, QueueFullError } from '../src/index.js';
import type { ThrottleKey, RunLimitConfig } from '../src/index.js';
import Redis from 'ioredis';

// Create a mock Redis instance
function createMockRedis() {
  const store = new Map<string, string>();
  const timers = new Map<string, NodeJS.Timeout>();
  let scriptCounter = 0;

  const mockRedis = {
    status: 'ready',
    
    // Basic commands
    get: vi.fn(async (key: string) => store.get(key) ?? null),
    set: vi.fn(async (key: string, value: string, ...args: unknown[]) => {
      store.set(key, value);
      // Handle PX option for TTL
      const pxIndex = args.indexOf('PX');
      if (pxIndex !== -1 && args[pxIndex + 1]) {
        const ttl = args[pxIndex + 1] as number;
        const existing = timers.get(key);
        if (existing) clearTimeout(existing);
        timers.set(key, setTimeout(() => store.delete(key), ttl));
      }
      return 'OK';
    }),
    del: vi.fn(async (key: string) => {
      const existed = store.has(key);
      store.delete(key);
      const timer = timers.get(key);
      if (timer) {
        clearTimeout(timer);
        timers.delete(key);
      }
      return existed ? 1 : 0;
    }),
    
    // Scripting
    script: vi.fn(async (cmd: string, script: string) => {
      // Return a fake SHA for each script loaded
      return `sha${++scriptCounter}`;
    }),
    evalsha: vi.fn(async (sha: string, numKeys: number, ...args: unknown[]) => {
      // Simple mock implementation of scripts
      const key = args[0] as string;
      
      if (sha.includes('1')) {
        // setThrottle script - just store the value
        const state = args[numKeys] as string;
        store.set(key, state);
        return 1;
      } else if (sha.includes('2')) {
        // acquireLock script
        if (store.has(key)) return 0;
        store.set(key, args[numKeys] as string);
        return 1;
      } else if (sha.includes('3')) {
        // releaseLock script
        const value = args[numKeys] as string;
        if (store.get(key) === value) {
          store.delete(key);
          return 1;
        }
        return 0;
      } else if (sha.includes('4')) {
        // extendLock script
        const value = args[numKeys] as string;
        return store.get(key) === value ? 1 : 0;
      }
      return 1;
    }),
    defineCommand: vi.fn(),
    
    // Scanning
    scan: vi.fn(async (cursor: string, ...args: unknown[]) => {
      const keys = [...store.keys()].filter(k => k.includes('throttle:'));
      return ['0', keys];
    }),
    
    // Pub/Sub
    publish: vi.fn(async () => 1),
    subscribe: vi.fn(async () => {}),
    unsubscribe: vi.fn(async () => {}),
    psubscribe: vi.fn(async () => {}),
    punsubscribe: vi.fn(async () => {}),
    on: vi.fn((event: string, handler: Function) => mockRedis),
    off: vi.fn((event: string, handler: Function) => mockRedis),
    once: vi.fn((event: string, handler: Function) => {
      if (event === 'ready') {
        setTimeout(() => handler(), 0);
      }
      return mockRedis;
    }),
    removeListener: vi.fn(() => mockRedis),
    removeAllListeners: vi.fn(() => mockRedis),
    
    // Connection
    connect: vi.fn(async () => {}),
    quit: vi.fn(async () => 'OK'),
    disconnect: vi.fn(),
    ping: vi.fn(async () => 'PONG'),
    
    // Duplicate for pub/sub
    duplicate: vi.fn(() => {
      const dup = createMockRedis();
      dup._store = store; // Share store
      return dup;
    }),
    
    // Internal store access for tests
    _store: store,
    _clearStore: () => {
      store.clear();
      for (const timer of timers.values()) {
        clearTimeout(timer);
      }
      timers.clear();
      scriptCounter = 0;
    },
  };

  return mockRedis;
}

describe('RunLimit', () => {
  let mockRedis: ReturnType<typeof createMockRedis>;
  let runlimit: RunLimit;

  beforeEach(() => {
    mockRedis = createMockRedis();
  });

  afterEach(async () => {
    if (runlimit) {
      try {
        await runlimit.disconnect(false);
      } catch {
        // Ignore
      }
    }
    mockRedis._clearStore();
    vi.clearAllMocks();
  });

  describe('configuration', () => {
    it('should accept minimal config', () => {
      runlimit = new RunLimit({
        redis: { client: mockRedis as unknown as Redis },
      });

      expect(runlimit.getInstanceId()).toBeDefined();
      expect(runlimit.getInstanceId()).toMatch(/^runlimit-/);
    });

    it('should accept custom instance ID', () => {
      runlimit = new RunLimit({
        redis: { client: mockRedis as unknown as Redis },
        instanceId: 'custom-instance-123',
      });

      expect(runlimit.getInstanceId()).toBe('custom-instance-123');
    });

    it('should accept all config options', () => {
      runlimit = new RunLimit({
        redis: { client: mockRedis as unknown as Redis },
        instanceId: 'test',
        defaultMaxRetries: 5,
        pollIntervalMs: 2000,
        requestTimeoutMs: 60000,
        shutdownTimeoutMs: 10000,
        circuitBreakerThreshold: 10,
        circuitBreakerResetMs: 30000,
        maxQueueSize: 5000,
        maxQueueSizePerKey: 500,
        enableMetrics: true,
        metricsFlushIntervalMs: 15000,
      });

      expect(runlimit.getInstanceId()).toBe('test');
    });
  });

  describe('connection', () => {
    it('should emit connected event on successful connection', async () => {
      runlimit = new RunLimit({
        redis: { client: mockRedis as unknown as Redis },
      });

      const connectedHandler = vi.fn();
      runlimit.on('connected', connectedHandler);

      await runlimit.connect();

      expect(connectedHandler).toHaveBeenCalled();
      expect(runlimit.isReady()).toBe(true);
    });

    it('should handle multiple connect calls gracefully', async () => {
      runlimit = new RunLimit({
        redis: { client: mockRedis as unknown as Redis },
      });

      await runlimit.connect();
      
      // Second connect should be a no-op
      await runlimit.connect();
      
      expect(runlimit.isReady()).toBe(true);
    });

    it('should emit disconnected event on disconnect', async () => {
      runlimit = new RunLimit({
        redis: { client: mockRedis as unknown as Redis },
      });

      const disconnectedHandler = vi.fn();
      runlimit.on('disconnected', disconnectedHandler);

      await runlimit.connect();
      await runlimit.disconnect(false);

      expect(disconnectedHandler).toHaveBeenCalled();
      expect(runlimit.isReady()).toBe(false);
    });
  });

  describe('isReady', () => {
    it('should return false when not connected', () => {
      runlimit = new RunLimit({
        redis: { client: mockRedis as unknown as Redis },
      });

      expect(runlimit.isReady()).toBe(false);
    });

    it('should return true when connected', async () => {
      runlimit = new RunLimit({
        redis: { client: mockRedis as unknown as Redis },
      });

      await runlimit.connect();

      expect(runlimit.isReady()).toBe(true);
    });
  });

  describe('metrics', () => {
    it('should return metrics snapshot', async () => {
      runlimit = new RunLimit({
        redis: { client: mockRedis as unknown as Redis },
        enableMetrics: true,
      });

      await runlimit.connect();

      const metrics = runlimit.getMetrics();

      expect(metrics).toHaveProperty('totalRequests');
      expect(metrics).toHaveProperty('rateLimitedRequests');
      expect(metrics).toHaveProperty('queuedRequests');
    });

    it('should reset metrics', async () => {
      runlimit = new RunLimit({
        redis: { client: mockRedis as unknown as Redis },
        enableMetrics: true,
      });

      await runlimit.connect();

      // Get initial metrics
      const before = runlimit.getMetrics();

      // Reset
      runlimit.resetMetrics();

      const after = runlimit.getMetrics();

      expect(after.totalRequests).toBe(0);
    });
  });

  describe('queue stats', () => {
    it('should return queue statistics', async () => {
      runlimit = new RunLimit({
        redis: { client: mockRedis as unknown as Redis },
      });

      await runlimit.connect();

      const stats = runlimit.getQueueStats();

      expect(stats).toHaveProperty('totalEnqueued');
      expect(stats).toHaveProperty('totalDequeued');
      expect(stats).toHaveProperty('totalTimedOut');
      expect(stats).toHaveProperty('totalRejected');
    });
  });

  describe('Priority enum', () => {
    it('should export Priority enum', () => {
      expect(Priority.LOW).toBe(0);
      expect(Priority.NORMAL).toBe(1);
      expect(Priority.HIGH).toBe(2);
      expect(Priority.CRITICAL).toBe(3);
    });
  });
});

describe('RunLimit execute', () => {
  let mockRedis: ReturnType<typeof createMockRedis>;
  let runlimit: RunLimit;

  beforeEach(async () => {
    mockRedis = createMockRedis();
    runlimit = new RunLimit({
      redis: { client: mockRedis as unknown as Redis },
      defaultMaxRetries: 2,
    });
    await runlimit.connect();
  });

  afterEach(async () => {
    await runlimit.disconnect(false);
    mockRedis._clearStore();
  });

  it('should execute function when not throttled', async () => {
    const key: ThrottleKey = { provider: 'openai', model: 'gpt-4', endpoint: 'chat' };
    const fn = vi.fn().mockResolvedValue('success');

    const result = await runlimit.execute(key, fn);

    expect(result).toBe('success');
    expect(fn).toHaveBeenCalledTimes(1);
  });

  it('should throw when not connected', async () => {
    await runlimit.disconnect(false);

    const key: ThrottleKey = { provider: 'openai', model: 'gpt-4', endpoint: 'chat' };
    const fn = vi.fn().mockResolvedValue('success');

    await expect(runlimit.execute(key, fn)).rejects.toThrow('not connected');
  });

  it('should pass through non-rate-limit errors', async () => {
    const key: ThrottleKey = { provider: 'openai', model: 'gpt-4', endpoint: 'chat' };
    const error = new Error('Some other error');
    const fn = vi.fn().mockRejectedValue(error);

    await expect(runlimit.execute(key, fn)).rejects.toThrow('Some other error');
  });

  it('should accept priority option', async () => {
    const key: ThrottleKey = { provider: 'openai', model: 'gpt-4', endpoint: 'chat' };
    const fn = vi.fn().mockResolvedValue('success');

    const result = await runlimit.execute(key, fn, { priority: Priority.HIGH });

    expect(result).toBe('success');
  });
});

describe('RunLimit health check', () => {
  let mockRedis: ReturnType<typeof createMockRedis>;
  let runlimit: RunLimit;

  beforeEach(async () => {
    mockRedis = createMockRedis();
    runlimit = new RunLimit({
      redis: { client: mockRedis as unknown as Redis },
    });
    await runlimit.connect();
  });

  afterEach(async () => {
    await runlimit.disconnect(false);
    mockRedis._clearStore();
  });

  it('should return health status', async () => {
    const health = await runlimit.healthCheck();

    expect(health).toHaveProperty('healthy');
    expect(health).toHaveProperty('redis');
    expect(health).toHaveProperty('queue');
    expect(health).toHaveProperty('circuitBreaker');

    expect(health.redis).toHaveProperty('connected');
    expect(health.redis).toHaveProperty('reconnectAttempts');

    expect(health.queue).toHaveProperty('healthy');
    expect(health.queue).toHaveProperty('totalQueued');
    expect(health.queue).toHaveProperty('oldestRequestMs');

    expect(health.circuitBreaker).toHaveProperty('open');
    expect(health.circuitBreaker).toHaveProperty('failures');
  });

  it('should report healthy when everything is normal', async () => {
    const health = await runlimit.healthCheck();

    expect(health.healthy).toBe(true);
    expect(health.circuitBreaker.open).toBe(false);
    expect(health.queue.healthy).toBe(true);
  });
});

console.log('✅ RunLimit tests defined successfully');
