/**
 * Redis store for distributed throttle state management
 * Enterprise-grade implementation with:
 * - Atomic operations using Lua scripts
 * - Connection resilience with auto-reconnect
 * - SCAN instead of KEYS for production safety
 * - Distributed locking for queue coordination
 * - Health checks
 */

import Redis from 'ioredis';
import type {
  RedisConfig,
  ThrottleState,
  ThrottleKey,
  PubSubMessage,
} from './types.js';

const DEFAULT_KEY_PREFIX = 'runlimit:';
const THROTTLE_KEY_PREFIX = 'throttle:';
const LOCK_KEY_PREFIX = 'lock:';
const PUBSUB_CHANNEL = 'runlimit:events';
const DEFAULT_LOCK_TTL_MS = 30000;
const DEFAULT_RECONNECT_DELAY_MS = 1000;
const MAX_RECONNECT_DELAY_MS = 30000;

/**
 * Lua script for atomic throttle state update
 * Handles read-modify-write atomically to prevent race conditions
 */
const SET_THROTTLE_SCRIPT = `
local key = KEYS[1]
local state = ARGV[1]
local ttl = tonumber(ARGV[2])

-- Get existing throttle count
local existing = redis.call('GET', key)
local throttleCount = 1

if existing then
  local decoded = cjson.decode(existing)
  if decoded and decoded.throttleCount then
    throttleCount = decoded.throttleCount + 1
  end
end

-- Update state with new throttle count
local newState = cjson.decode(state)
newState.throttleCount = throttleCount
local encoded = cjson.encode(newState)

-- Set with TTL
redis.call('SET', key, encoded, 'PX', ttl)

return throttleCount
`;

/**
 * Lua script for acquiring a distributed lock
 * Returns 1 if acquired, 0 if already held
 */
const ACQUIRE_LOCK_SCRIPT = `
local key = KEYS[1]
local value = ARGV[1]
local ttl = tonumber(ARGV[2])

local result = redis.call('SET', key, value, 'NX', 'PX', ttl)
if result then
  return 1
else
  return 0
end
`;

/**
 * Lua script for releasing a lock (only if we own it)
 */
const RELEASE_LOCK_SCRIPT = `
local key = KEYS[1]
local value = ARGV[1]

local current = redis.call('GET', key)
if current == value then
  redis.call('DEL', key)
  return 1
else
  return 0
end
`;

/**
 * Lua script for extending lock TTL (only if we own it)
 */
const EXTEND_LOCK_SCRIPT = `
local key = KEYS[1]
local value = ARGV[1]
local ttl = tonumber(ARGV[2])

local current = redis.call('GET', key)
if current == value then
  redis.call('PEXPIRE', key, ttl)
  return 1
else
  return 0
end
`;

export interface RedisStoreEvents {
  connected: () => void;
  disconnected: () => void;
  reconnecting: (attempt: number) => void;
  error: (error: Error) => void;
}

export class RedisStore {
  private client: Redis;
  private subscriber: Redis | null = null;
  private readonly keyPrefix: string;
  private readonly ownClient: boolean;
  private messageHandlers: Set<(message: PubSubMessage) => void> = new Set();
  private eventHandlers: Map<keyof RedisStoreEvents, Set<Function>> = new Map();
  private isConnected = false;
  private isConnecting = false;
  private reconnectAttempts = 0;
  private reconnectTimer: NodeJS.Timeout | null = null;
  private readonly maxReconnectAttempts: number;
  private readonly reconnectDelayMs: number;

  // Lua script SHAs (loaded on connect)
  private setThrottleScriptSha: string | null = null;
  private acquireLockScriptSha: string | null = null;
  private releaseLockScriptSha: string | null = null;
  private extendLockScriptSha: string | null = null;

  constructor(config: RedisConfig) {
    this.keyPrefix = config.keyPrefix ?? DEFAULT_KEY_PREFIX;
    this.maxReconnectAttempts = config.options?.maxReconnectAttempts ?? 10;
    this.reconnectDelayMs = config.options?.reconnectDelayMs ?? DEFAULT_RECONNECT_DELAY_MS;

    if (config.client) {
      this.client = config.client;
      this.ownClient = false;
    } else if (config.url) {
      this.client = new Redis(config.url, {
        ...config.options,
        lazyConnect: true,
        retryStrategy: (times) => this.retryStrategy(times),
        enableReadyCheck: true,
        maxRetriesPerRequest: 3,
      });
      this.ownClient = true;
    } else {
      this.client = new Redis({
        host: config.host ?? 'localhost',
        port: config.port ?? 6379,
        password: config.password,
        db: config.db ?? 0,
        ...config.options,
        lazyConnect: true,
        retryStrategy: (times) => this.retryStrategy(times),
        enableReadyCheck: true,
        maxRetriesPerRequest: 3,
      });
      this.ownClient = true;
    }

    // Set up event handlers for connection management
    this.setupClientEvents(this.client);
  }

  /**
   * Retry strategy for Redis connection
   */
  private retryStrategy(times: number): number | null {
    if (times > this.maxReconnectAttempts) {
      this.emitEvent('error', new Error(`Max reconnection attempts (${this.maxReconnectAttempts}) exceeded`));
      return null; // Stop retrying
    }

    this.reconnectAttempts = times;
    this.emitEvent('reconnecting', times);

    // Exponential backoff with jitter
    const delay = Math.min(
      this.reconnectDelayMs * Math.pow(2, times - 1) + Math.random() * 1000,
      MAX_RECONNECT_DELAY_MS
    );

    return delay;
  }

  /**
   * Set up event handlers on Redis client
   */
  private setupClientEvents(client: Redis): void {
    client.on('connect', () => {
      this.reconnectAttempts = 0;
    });

    client.on('ready', () => {
      this.isConnected = true;
      this.emitEvent('connected');
    });

    client.on('close', () => {
      this.isConnected = false;
      this.emitEvent('disconnected');
    });

    client.on('error', (err) => {
      this.emitEvent('error', err);
    });
  }

  /**
   * Connect to Redis and set up pub/sub
   */
  async connect(): Promise<void> {
    if (this.isConnected || this.isConnecting) return;

    this.isConnecting = true;

    try {
      if (this.ownClient) {
        await this.client.connect();
      }

      // Load Lua scripts
      await this.loadScripts();

      // Create a duplicate connection for pub/sub subscriber
      this.subscriber = this.client.duplicate();
      this.setupClientEvents(this.subscriber);
      await this.subscriber.connect();

      // Subscribe to the events channel
      await this.subscriber.subscribe(PUBSUB_CHANNEL);

      this.subscriber.on('message', (_channel: string, message: string) => {
        this.handleMessage(message);
      });

      this.isConnected = true;
      this.isConnecting = false;
      this.emitEvent('connected');
    } catch (error) {
      this.isConnecting = false;
      throw error;
    }
  }

  /**
   * Load Lua scripts into Redis
   */
  private async loadScripts(): Promise<void> {
    this.setThrottleScriptSha = await this.client.script('LOAD', SET_THROTTLE_SCRIPT) as string;
    this.acquireLockScriptSha = await this.client.script('LOAD', ACQUIRE_LOCK_SCRIPT) as string;
    this.releaseLockScriptSha = await this.client.script('LOAD', RELEASE_LOCK_SCRIPT) as string;
    this.extendLockScriptSha = await this.client.script('LOAD', EXTEND_LOCK_SCRIPT) as string;
  }

  /**
   * Handle incoming pub/sub message with error handling
   */
  private handleMessage(message: string): void {
    try {
      const parsed = JSON.parse(message) as PubSubMessage;
      for (const handler of this.messageHandlers) {
        try {
          handler(parsed);
        } catch (handlerError) {
          this.emitEvent('error', handlerError instanceof Error ? handlerError : new Error(String(handlerError)));
        }
      }
    } catch {
      // Ignore invalid JSON messages
    }
  }

  /**
   * Disconnect from Redis with graceful cleanup
   */
  async disconnect(): Promise<void> {
    if (!this.isConnected && !this.isConnecting) return;

    // Clear any pending reconnect
    if (this.reconnectTimer) {
      clearTimeout(this.reconnectTimer);
      this.reconnectTimer = null;
    }

    try {
      if (this.subscriber) {
        await this.subscriber.unsubscribe(PUBSUB_CHANNEL);
        this.subscriber.removeAllListeners();
        await this.subscriber.quit();
        this.subscriber = null;
      }

      if (this.ownClient) {
        this.client.removeAllListeners();
        await this.client.quit();
      }
    } finally {
      this.isConnected = false;
      this.isConnecting = false;
    }
  }

  /**
   * Subscribe to pub/sub messages
   */
  onMessage(handler: (message: PubSubMessage) => void): () => void {
    this.messageHandlers.add(handler);
    return () => {
      this.messageHandlers.delete(handler);
    };
  }

  /**
   * Subscribe to store events
   */
  on<K extends keyof RedisStoreEvents>(event: K, handler: RedisStoreEvents[K]): () => void {
    if (!this.eventHandlers.has(event)) {
      this.eventHandlers.set(event, new Set());
    }
    this.eventHandlers.get(event)!.add(handler);
    return () => {
      this.eventHandlers.get(event)?.delete(handler);
    };
  }

  /**
   * Emit an event
   */
  private emitEvent<K extends keyof RedisStoreEvents>(
    event: K,
    ...args: Parameters<RedisStoreEvents[K]>
  ): void {
    const handlers = this.eventHandlers.get(event);
    if (handlers) {
      for (const handler of handlers) {
        try {
          (handler as Function)(...args);
        } catch {
          // Ignore handler errors
        }
      }
    }
  }

  /**
   * Publish a message to all connected clients
   */
  async publish(message: PubSubMessage): Promise<void> {
    this.ensureConnected();
    await this.client.publish(PUBSUB_CHANNEL, JSON.stringify(message));
  }

  /**
   * Ensure Redis is connected
   */
  private ensureConnected(): void {
    if (!this.isConnected) {
      throw new Error('Redis is not connected. Call connect() first.');
    }
  }

  /**
   * Build the Redis key for a throttle entry
   */
  private buildThrottleKey(key: ThrottleKey): string {
    // Sanitize key components to prevent injection
    const sanitize = (s: string) => s.replace(/[:\s]/g, '_');
    return `${this.keyPrefix}${THROTTLE_KEY_PREFIX}${sanitize(key.provider)}:${sanitize(key.model)}:${sanitize(key.endpoint)}`;
  }

  /**
   * Build the Redis key for a lock
   */
  private buildLockKey(key: ThrottleKey): string {
    const sanitize = (s: string) => s.replace(/[:\s]/g, '_');
    return `${this.keyPrefix}${LOCK_KEY_PREFIX}${sanitize(key.provider)}:${sanitize(key.model)}:${sanitize(key.endpoint)}`;
  }

  /**
   * Get the current throttle state for a key
   */
  async getThrottleState(key: ThrottleKey): Promise<ThrottleState | null> {
    this.ensureConnected();
    const redisKey = this.buildThrottleKey(key);
    const data = await this.client.get(redisKey);

    if (!data) return null;

    try {
      const state = JSON.parse(data) as ThrottleState;

      // Check if throttle has expired (defense in depth - TTL should handle this)
      if (state.retryAfter <= Date.now()) {
        return null;
      }

      return state;
    } catch {
      return null;
    }
  }

  /**
   * Set throttle state for a key (atomic operation)
   */
  async setThrottleState(
    key: ThrottleKey,
    state: ThrottleState
  ): Promise<number> {
    this.ensureConnected();
    const redisKey = this.buildThrottleKey(key);
    const ttlMs = Math.max(1, state.retryAfter - Date.now());

    if (!this.setThrottleScriptSha) {
      throw new Error('Lua scripts not loaded. Call connect() first.');
    }

    // Use Lua script for atomic operation
    const throttleCount = await this.client.evalsha(
      this.setThrottleScriptSha,
      1,
      redisKey,
      JSON.stringify(state),
      ttlMs.toString()
    ) as number;

    // Notify all clients
    await this.publish({ type: 'throttle', key, state: { ...state, throttleCount } });

    return throttleCount;
  }

  /**
   * Clear throttle state for a key
   */
  async clearThrottleState(key: ThrottleKey): Promise<void> {
    this.ensureConnected();
    const redisKey = this.buildThrottleKey(key);
    await this.client.del(redisKey);

    // Notify all clients
    await this.publish({ type: 'unthrottle', key });
  }

  /**
   * Check if a key is currently throttled
   */
  async isThrottled(key: ThrottleKey): Promise<boolean> {
    const state = await this.getThrottleState(key);
    return state !== null && state.throttled;
  }

  /**
   * Get time remaining until throttle expires (ms)
   */
  async getTimeUntilRetry(key: ThrottleKey): Promise<number> {
    const state = await this.getThrottleState(key);
    if (!state) return 0;

    const remaining = state.retryAfter - Date.now();
    return Math.max(0, remaining);
  }

  /**
   * Get all currently throttled keys using SCAN (production-safe)
   */
  async getAllThrottledKeys(): Promise<ThrottleKey[]> {
    this.ensureConnected();
    const pattern = `${this.keyPrefix}${THROTTLE_KEY_PREFIX}*`;
    const throttledKeys: ThrottleKey[] = [];

    let cursor = '0';
    do {
      const [nextCursor, keys] = await this.client.scan(
        cursor,
        'MATCH',
        pattern,
        'COUNT',
        100
      );
      cursor = nextCursor;

      for (const redisKey of keys) {
        const parts = redisKey
          .replace(`${this.keyPrefix}${THROTTLE_KEY_PREFIX}`, '')
          .split(':');

        if (parts.length >= 3) {
          throttledKeys.push({
            provider: parts[0] as ThrottleKey['provider'],
            model: parts[1],
            endpoint: parts.slice(2).join(':'),
          });
        }
      }
    } while (cursor !== '0');

    return throttledKeys;
  }

  /**
   * Acquire a distributed lock
   * @returns Lock token if acquired, null if lock is held by another process
   */
  async acquireLock(
    key: ThrottleKey,
    instanceId: string,
    ttlMs: number = DEFAULT_LOCK_TTL_MS
  ): Promise<string | null> {
    this.ensureConnected();
    const lockKey = this.buildLockKey(key);
    const lockValue = `${instanceId}:${Date.now()}`;

    if (!this.acquireLockScriptSha) {
      throw new Error('Lua scripts not loaded. Call connect() first.');
    }

    const result = await this.client.evalsha(
      this.acquireLockScriptSha,
      1,
      lockKey,
      lockValue,
      ttlMs.toString()
    );

    return result === 1 ? lockValue : null;
  }

  /**
   * Release a distributed lock
   * @returns true if lock was released, false if we didn't own it
   */
  async releaseLock(key: ThrottleKey, lockToken: string): Promise<boolean> {
    this.ensureConnected();
    const lockKey = this.buildLockKey(key);

    if (!this.releaseLockScriptSha) {
      throw new Error('Lua scripts not loaded. Call connect() first.');
    }

    const result = await this.client.evalsha(
      this.releaseLockScriptSha,
      1,
      lockKey,
      lockToken
    );

    return result === 1;
  }

  /**
   * Extend a lock's TTL
   * @returns true if lock was extended, false if we didn't own it
   */
  async extendLock(
    key: ThrottleKey,
    lockToken: string,
    ttlMs: number = DEFAULT_LOCK_TTL_MS
  ): Promise<boolean> {
    this.ensureConnected();
    const lockKey = this.buildLockKey(key);

    if (!this.extendLockScriptSha) {
      throw new Error('Lua scripts not loaded. Call connect() first.');
    }

    const result = await this.client.evalsha(
      this.extendLockScriptSha,
      1,
      lockKey,
      lockToken,
      ttlMs.toString()
    );

    return result === 1;
  }

  /**
   * Health check - returns true if Redis is responsive
   */
  async healthCheck(): Promise<boolean> {
    if (!this.isConnected) return false;

    try {
      const result = await this.client.ping();
      return result === 'PONG';
    } catch {
      return false;
    }
  }

  /**
   * Get connection status
   */
  getConnectionStatus(): {
    connected: boolean;
    reconnectAttempts: number;
  } {
    return {
      connected: this.isConnected,
      reconnectAttempts: this.reconnectAttempts,
    };
  }

  /**
   * Get the underlying Redis client (for advanced use cases)
   */
  getClient(): Redis {
    return this.client;
  }
}

/**
 * Helper to serialize throttle key to string
 */
export function throttleKeyToString(key: ThrottleKey): string {
  return `${key.provider}:${key.model}:${key.endpoint}`;
}

/**
 * Helper to parse throttle key from string
 */
export function stringToThrottleKey(str: string): ThrottleKey {
  const parts = str.split(':');
  return {
    provider: parts[0] as ThrottleKey['provider'],
    model: parts[1] || 'unknown',
    endpoint: parts.slice(2).join(':') || 'unknown',
  };
}
