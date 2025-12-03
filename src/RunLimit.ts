/**
 * Core RunLimit class - orchestrates rate limiting across distributed clients
 * 
 * Enterprise-grade implementation with:
 * - Distributed locking to prevent thundering herd
 * - Circuit breaker pattern
 * - Graceful shutdown with request draining
 * - Memory leak prevention
 * - Comprehensive health checks
 * - Request timeouts
 */

import { EventEmitter } from 'events';
import type {
  RunLimitConfig,
  ThrottleKey,
  ThrottleState,
  ThrottleInfo,
  QueueInfo,
  Priority,
  MetricsSnapshot,
  PubSubMessage,
  WrapperOptions,
  Provider,
} from './types.js';
import { Priority as PriorityEnum } from './types.js';
import { RedisStore, throttleKeyToString } from './RedisStore.js';
import { PriorityQueue } from './PriorityQueue.js';
import { MetricsCollector } from './MetricsCollector.js';
import { parseRateLimitError } from './utils/rateLimitParser.js';

// Re-export for convenience
export { Priority } from './types.js';
export { QueueFullError, QueueTimeoutError } from './PriorityQueue.js';

const DEFAULT_MAX_RETRIES = 3;
const DEFAULT_POLL_INTERVAL_MS = 1000;
const DEFAULT_METRICS_FLUSH_INTERVAL_MS = 30000;
const DEFAULT_REQUEST_TIMEOUT_MS = 300000; // 5 minutes
const DEFAULT_SHUTDOWN_TIMEOUT_MS = 30000; // 30 seconds
const LOCK_TTL_MS = 30000;
const LOCK_EXTEND_INTERVAL_MS = 10000;

/**
 * Generate unique instance ID
 */
function generateInstanceId(): string {
  return `runlimit-${Date.now()}-${Math.random().toString(36).substring(2, 9)}`;
}

export interface RunLimitEventMap {
  throttled: [info: ThrottleInfo];
  unthrottled: [key: ThrottleKey];
  queued: [info: QueueInfo];
  dequeued: [info: QueueInfo];
  timeout: [requestId: string, key: ThrottleKey];
  error: [error: Error];
  metrics: [snapshot: MetricsSnapshot];
  connected: [];
  disconnected: [];
  reconnecting: [attempt: number];
}

export interface RunLimitHealthStatus {
  healthy: boolean;
  redis: {
    connected: boolean;
    reconnectAttempts: number;
  };
  queue: {
    healthy: boolean;
    totalQueued: number;
    oldestRequestMs: number;
  };
  circuitBreaker: {
    open: boolean;
    failures: number;
  };
}

/**
 * Circuit breaker state
 */
interface CircuitBreakerState {
  failures: number;
  lastFailure: number;
  isOpen: boolean;
  openedAt: number;
}

export class RunLimit extends EventEmitter<RunLimitEventMap> {
  private readonly store: RedisStore;
  private readonly queue: PriorityQueue;
  private readonly metrics: MetricsCollector;
  private readonly instanceId: string;
  private readonly defaultMaxRetries: number;
  private readonly pollIntervalMs: number;
  private readonly requestTimeoutMs: number;
  private readonly shutdownTimeoutMs: number;

  private pollTimers: Map<string, NodeJS.Timeout> = new Map();
  private lockExtendTimers: Map<string, NodeJS.Timeout> = new Map();
  private activeLocks: Map<string, string> = new Map(); // key -> lockToken
  private metricsFlushTimer: NodeJS.Timeout | null = null;
  private isConnected = false;
  private isShuttingDown = false;
  private unsubscribeMessage: (() => void) | null = null;
  private unsubscribeRedisEvents: (() => void)[] = [];

  // Circuit breaker per key
  private circuitBreakers: Map<string, CircuitBreakerState> = new Map();
  private readonly circuitBreakerThreshold: number;
  private readonly circuitBreakerResetMs: number;

  // Track wrapped clients for cleanup
  private wrappedClientCleanup: Set<() => void> = new Set();

  // In-flight requests for graceful shutdown
  private inFlightRequests: Set<string> = new Set();

  constructor(config: RunLimitConfig) {
    super();

    this.instanceId = config.instanceId ?? generateInstanceId();
    this.defaultMaxRetries = config.defaultMaxRetries ?? DEFAULT_MAX_RETRIES;
    this.pollIntervalMs = config.pollIntervalMs ?? DEFAULT_POLL_INTERVAL_MS;
    this.requestTimeoutMs = config.requestTimeoutMs ?? DEFAULT_REQUEST_TIMEOUT_MS;
    this.shutdownTimeoutMs = config.shutdownTimeoutMs ?? DEFAULT_SHUTDOWN_TIMEOUT_MS;
    this.circuitBreakerThreshold = config.circuitBreakerThreshold ?? 5;
    this.circuitBreakerResetMs = config.circuitBreakerResetMs ?? 60000;

    // Initialize components
    this.store = new RedisStore(config.redis);
    this.queue = new PriorityQueue({
      maxQueueSize: config.maxQueueSize,
      maxQueueSizePerKey: config.maxQueueSizePerKey,
      defaultTimeoutMs: this.requestTimeoutMs,
    });
    this.metrics = new MetricsCollector(config.enableMetrics ?? true);

    // Wire up queue events
    this.queue.onQueued((info) => {
      this.emit('queued', info);
    });

    this.queue.onDequeued((info) => {
      this.emit('dequeued', info);
    });

    this.queue.onTimeout((requestId, key) => {
      this.emit('timeout', requestId, key);
    });

    // Start metrics flush interval if enabled
    if (config.enableMetrics !== false) {
      const flushInterval =
        config.metricsFlushIntervalMs ?? DEFAULT_METRICS_FLUSH_INTERVAL_MS;
      this.metricsFlushTimer = setInterval(() => {
        this.emit('metrics', this.metrics.getSnapshot());
      }, flushInterval);
      // Prevent timer from keeping process alive
      this.metricsFlushTimer.unref?.();
    }
  }

  /**
   * Connect to Redis and start listening for events
   */
  async connect(): Promise<void> {
    if (this.isConnected) return;
    if (this.isShuttingDown) {
      throw new Error('Cannot connect during shutdown');
    }

    // Wire up Redis store events before connecting
    this.unsubscribeRedisEvents.push(
      this.store.on('connected', () => this.emit('connected')),
      this.store.on('disconnected', () => this.emit('disconnected')),
      this.store.on('reconnecting', (attempt) => this.emit('reconnecting', attempt)),
      this.store.on('error', (error) => this.emit('error', error))
    );

    await this.store.connect();

    // Subscribe to pub/sub messages from other instances
    this.unsubscribeMessage = this.store.onMessage((message) => {
      this.handlePubSubMessage(message);
    });

    this.isConnected = true;
    this.emit('connected');
  }

  /**
   * Disconnect from Redis and clean up
   * @param graceful If true, wait for in-flight requests to complete
   */
  async disconnect(graceful = true): Promise<void> {
    if (!this.isConnected && !this.isShuttingDown) return;

    this.isShuttingDown = true;

    // Stop accepting new requests
    // In-flight requests will complete or timeout

    if (graceful && this.inFlightRequests.size > 0) {
      // Wait for in-flight requests to complete with timeout
      await this.waitForInFlightRequests();
    }

    // Stop all poll timers
    for (const timer of this.pollTimers.values()) {
      clearInterval(timer);
    }
    this.pollTimers.clear();

    // Stop all lock extend timers
    for (const timer of this.lockExtendTimers.values()) {
      clearInterval(timer);
    }
    this.lockExtendTimers.clear();

    // Release all locks
    for (const [keyStr, lockToken] of this.activeLocks.entries()) {
      try {
        const key = this.parseKeyString(keyStr);
        await this.store.releaseLock(key, lockToken);
      } catch {
        // Ignore errors during shutdown
      }
    }
    this.activeLocks.clear();

    // Stop metrics flush
    if (this.metricsFlushTimer) {
      clearInterval(this.metricsFlushTimer);
      this.metricsFlushTimer = null;
    }

    // Unsubscribe from pub/sub
    if (this.unsubscribeMessage) {
      this.unsubscribeMessage();
      this.unsubscribeMessage = null;
    }

    // Unsubscribe from Redis events
    for (const unsub of this.unsubscribeRedisEvents) {
      unsub();
    }
    this.unsubscribeRedisEvents = [];

    // Clean up wrapped client event listeners
    for (const cleanup of this.wrappedClientCleanup) {
      cleanup();
    }
    this.wrappedClientCleanup.clear();

    // Reject all queued requests
    this.queue.rejectAllGlobal(
      new Error('RunLimit disconnected - all queued requests cancelled')
    );

    await this.store.disconnect();
    this.isConnected = false;
    this.isShuttingDown = false;
    this.emit('disconnected');
  }

  /**
   * Wait for in-flight requests to complete
   */
  private async waitForInFlightRequests(): Promise<void> {
    const startTime = Date.now();

    while (this.inFlightRequests.size > 0) {
      const elapsed = Date.now() - startTime;
      if (elapsed >= this.shutdownTimeoutMs) {
        this.emit('error', new Error(
          `Shutdown timeout: ${this.inFlightRequests.size} requests still in flight`
        ));
        break;
      }

      await new Promise((resolve) => setTimeout(resolve, 100));
    }
  }

  /**
   * Parse key string back to ThrottleKey
   */
  private parseKeyString(keyStr: string): ThrottleKey {
    const parts = keyStr.split(':');
    return {
      provider: parts[0] as ThrottleKey['provider'],
      model: parts[1] || 'unknown',
      endpoint: parts.slice(2).join(':') || 'unknown',
    };
  }

  /**
   * Handle incoming pub/sub message
   */
  private handlePubSubMessage(message: PubSubMessage): void {
    if (this.isShuttingDown) return;

    try {
      switch (message.type) {
        case 'throttle':
          // Another instance reported a throttle
          this.startPolling(message.key);
          this.emit('throttled', {
            key: message.key,
            retryAfterSeconds: message.state.retryAfterSeconds,
            error: new Error(message.state.reason),
            queueDepth: this.queue.getDepth(message.key),
          });
          break;

        case 'unthrottle':
          // Throttle cleared - try to process queue (with lock)
          this.tryProcessQueue(message.key);
          this.emit('unthrottled', message.key);
          break;
      }
    } catch (error) {
      this.emit('error', error instanceof Error ? error : new Error(String(error)));
    }
  }

  /**
   * Check circuit breaker status for a key
   */
  private isCircuitOpen(key: ThrottleKey): boolean {
    const keyStr = throttleKeyToString(key);
    const state = this.circuitBreakers.get(keyStr);

    if (!state || !state.isOpen) return false;

    // Check if circuit should be reset (half-open)
    const elapsed = Date.now() - state.openedAt;
    if (elapsed >= this.circuitBreakerResetMs) {
      state.isOpen = false;
      state.failures = 0;
      return false;
    }

    return true;
  }

  /**
   * Record a failure for circuit breaker
   */
  private recordCircuitFailure(key: ThrottleKey): void {
    const keyStr = throttleKeyToString(key);
    let state = this.circuitBreakers.get(keyStr);

    if (!state) {
      state = { failures: 0, lastFailure: 0, isOpen: false, openedAt: 0 };
      this.circuitBreakers.set(keyStr, state);
    }

    state.failures++;
    state.lastFailure = Date.now();

    if (state.failures >= this.circuitBreakerThreshold) {
      state.isOpen = true;
      state.openedAt = Date.now();
    }
  }

  /**
   * Reset circuit breaker on success
   */
  private resetCircuit(key: ThrottleKey): void {
    const keyStr = throttleKeyToString(key);
    const state = this.circuitBreakers.get(keyStr);
    if (state) {
      state.failures = 0;
      state.isOpen = false;
    }
  }

  /**
   * Report a rate limit error
   */
  async reportRateLimit(
    key: ThrottleKey,
    error: unknown,
    provider?: Provider
  ): Promise<void> {
    if (this.isShuttingDown) return;

    const info = parseRateLimitError(error, provider);

    if (!info.isRateLimited) return;

    // Record circuit breaker failure
    this.recordCircuitFailure(key);

    const state: ThrottleState = {
      throttled: true,
      retryAfter: Date.now() + info.retryAfterSeconds * 1000,
      retryAfterSeconds: info.retryAfterSeconds,
      reason: info.message,
      reportedBy: this.instanceId,
      reportedAt: Date.now(),
      throttleCount: 1,
    };

    await this.store.setThrottleState(key, state);

    // Record metrics
    this.metrics.recordRateLimit(key, info.retryAfterSeconds * 1000);

    // Start polling for this key
    this.startPolling(key);

    this.emit('throttled', {
      key,
      retryAfterSeconds: info.retryAfterSeconds,
      error: error instanceof Error ? error : new Error(String(error)),
      queueDepth: this.queue.getDepth(key),
    });
  }

  /**
   * Check if a key is currently throttled
   */
  async isThrottled(key: ThrottleKey): Promise<boolean> {
    return this.store.isThrottled(key);
  }

  /**
   * Get time until throttle expires
   */
  async getTimeUntilRetry(key: ThrottleKey): Promise<number> {
    return this.store.getTimeUntilRetry(key);
  }

  /**
   * Execute a function with rate limit handling
   */
  async execute<T>(
    key: ThrottleKey,
    fn: () => Promise<T>,
    options: {
      priority?: Priority;
      maxRetries?: number;
      provider?: Provider;
      timeoutMs?: number;
    } = {}
  ): Promise<T> {
    if (this.isShuttingDown) {
      throw new Error('RunLimit is shutting down');
    }

    if (!this.isConnected) {
      throw new Error('RunLimit is not connected. Call connect() first.');
    }

    // Check circuit breaker
    if (this.isCircuitOpen(key)) {
      throw new Error(`Circuit breaker is open for ${throttleKeyToString(key)}`);
    }

    const priority = options.priority ?? PriorityEnum.NORMAL;
    const maxRetries = options.maxRetries ?? this.defaultMaxRetries;
    const requestId = `${Date.now()}-${Math.random().toString(36).substring(2, 9)}`;

    // Track in-flight request
    this.inFlightRequests.add(requestId);

    try {
      // Record request start
      this.metrics.recordRequestStart(requestId, key);

      // Check if throttled
      const isThrottled = await this.store.isThrottled(key);

      if (isThrottled) {
        // Queue the request
        this.metrics.recordQueued(requestId, key);
        return await this.queue.enqueue(key, fn, priority, maxRetries, options.timeoutMs);
      }

      // Try to execute
      return await this.executeWithRetry(
        key,
        fn,
        requestId,
        priority,
        maxRetries,
        0,
        options.provider,
        options.timeoutMs
      );
    } finally {
      this.inFlightRequests.delete(requestId);
    }
  }

  /**
   * Execute with retry logic
   */
  private async executeWithRetry<T>(
    key: ThrottleKey,
    fn: () => Promise<T>,
    requestId: string,
    priority: Priority,
    maxRetries: number,
    retryCount: number,
    provider?: Provider,
    timeoutMs?: number
  ): Promise<T> {
    try {
      const result = await fn();
      this.metrics.recordRequestSuccess(requestId, key);
      this.resetCircuit(key);
      return result;
    } catch (error) {
      const info = parseRateLimitError(error, provider);

      if (info.isRateLimited) {
        // Report the rate limit
        await this.reportRateLimit(key, error, provider);

        if (retryCount < maxRetries) {
          // Queue for retry
          this.metrics.recordQueued(requestId, key);
          return this.queue.enqueue(
            key,
            () =>
              this.executeWithRetry(
                key,
                fn,
                requestId,
                priority,
                maxRetries,
                retryCount + 1,
                provider,
                timeoutMs
              ),
            priority,
            maxRetries - retryCount,
            timeoutMs
          );
        }
      }

      // Non-rate-limit error or max retries exceeded
      this.metrics.recordRequestFailure(requestId, key);
      throw error;
    }
  }

  /**
   * Start polling for throttle expiry
   */
  private startPolling(key: ThrottleKey): void {
    if (this.isShuttingDown) return;

    const keyStr = throttleKeyToString(key);

    // Already polling
    if (this.pollTimers.has(keyStr)) return;

    const timer = setInterval(async () => {
      if (this.isShuttingDown) {
        this.stopPolling(key);
        return;
      }

      try {
        const isThrottled = await this.store.isThrottled(key);

        if (!isThrottled) {
          // Throttle cleared
          this.stopPolling(key);
          await this.tryProcessQueue(key);
          this.emit('unthrottled', key);
        }
      } catch (error) {
        this.emit('error', error instanceof Error ? error : new Error(String(error)));
      }
    }, this.pollIntervalMs);

    // Prevent timer from keeping process alive
    timer.unref?.();
    this.pollTimers.set(keyStr, timer);
  }

  /**
   * Stop polling for a key
   */
  private stopPolling(key: ThrottleKey): void {
    const keyStr = throttleKeyToString(key);
    const timer = this.pollTimers.get(keyStr);

    if (timer) {
      clearInterval(timer);
      this.pollTimers.delete(keyStr);
    }
  }

  /**
   * Try to process queue with distributed lock (prevents thundering herd)
   */
  private async tryProcessQueue(key: ThrottleKey): Promise<void> {
    if (this.isShuttingDown) return;

    const keyStr = throttleKeyToString(key);

    // Try to acquire lock
    const lockToken = await this.store.acquireLock(key, this.instanceId, LOCK_TTL_MS);

    if (!lockToken) {
      // Another instance has the lock, it will process the queue
      return;
    }

    this.activeLocks.set(keyStr, lockToken);

    // Start lock extension timer
    const extendTimer = setInterval(async () => {
      try {
        const extended = await this.store.extendLock(key, lockToken, LOCK_TTL_MS);
        if (!extended) {
          // Lost the lock, stop processing
          clearInterval(extendTimer);
          this.lockExtendTimers.delete(keyStr);
          this.activeLocks.delete(keyStr);
        }
      } catch {
        // Ignore errors, lock will expire naturally
      }
    }, LOCK_EXTEND_INTERVAL_MS);

    extendTimer.unref?.();
    this.lockExtendTimers.set(keyStr, extendTimer);

    try {
      await this.processQueue(key);
    } finally {
      // Release lock
      clearInterval(extendTimer);
      this.lockExtendTimers.delete(keyStr);
      this.activeLocks.delete(keyStr);

      try {
        await this.store.releaseLock(key, lockToken);
      } catch {
        // Ignore errors, lock will expire naturally
      }
    }
  }

  /**
   * Process queued requests for a key
   */
  private async processQueue(key: ThrottleKey): Promise<void> {
    while (this.queue.getDepth(key) > 0 && !this.isShuttingDown) {
      // Check if still throttled before each request
      const isThrottled = await this.store.isThrottled(key);
      if (isThrottled) {
        this.startPolling(key);
        break;
      }

      const request = this.queue.dequeue(key);
      if (!request) break;

      const waitMs = Date.now() - request.queuedAt;
      this.metrics.recordDequeued(request.id, key, waitMs);

      try {
        const result = await request.execute();
        request.resolve(result);
        this.resetCircuit(key);
      } catch (error) {
        const info = parseRateLimitError(error);

        if (info.isRateLimited && request.retryCount < request.maxRetries) {
          // Re-queue with incremented retry
          await this.reportRateLimit(key, error);
          try {
            this.queue.enqueue(
              key,
              request.execute,
              request.priority,
              request.maxRetries - request.retryCount - 1
            ).then(request.resolve, request.reject);
          } catch (enqueueError) {
            // Queue might be full, reject the request
            request.reject(
              enqueueError instanceof Error ? enqueueError : new Error(String(enqueueError))
            );
          }
        } else {
          request.reject(
            error instanceof Error ? error : new Error(String(error))
          );
        }
      }
    }

    // Update queue depth metrics
    this.metrics.updateQueueDepth(key, this.queue.getDepth(key));
  }

  /**
   * Wrap an LLM client with rate limit handling
   */
  wrap<T extends object>(client: T, options: WrapperOptions): T {
    const cleanup = createClientWrapper(this, client, options);
    this.wrappedClientCleanup.add(cleanup);
    return client;
  }

  /**
   * Get current metrics snapshot
   */
  getMetrics(): MetricsSnapshot {
    return this.metrics.getSnapshot();
  }

  /**
   * Reset metrics
   */
  resetMetrics(): void {
    this.metrics.reset();
  }

  /**
   * Get all currently throttled keys
   */
  async getThrottledKeys(): Promise<ThrottleKey[]> {
    return this.store.getAllThrottledKeys();
  }

  /**
   * Get queue statistics
   */
  getQueueStats(): ReturnType<PriorityQueue['getStats']> {
    return this.queue.getStats();
  }

  /**
   * Manually clear throttle for a key
   */
  async clearThrottle(key: ThrottleKey): Promise<void> {
    await this.store.clearThrottleState(key);
    this.stopPolling(key);
    this.resetCircuit(key);
    await this.tryProcessQueue(key);
  }

  /**
   * Get the instance ID
   */
  getInstanceId(): string {
    return this.instanceId;
  }

  /**
   * Health check for monitoring
   */
  async healthCheck(): Promise<RunLimitHealthStatus> {
    const redisHealthy = await this.store.healthCheck();
    const redisStatus = this.store.getConnectionStatus();
    const queueStats = this.queue.getStats();

    let oldestRequestMs = 0;
    for (const stats of queueStats.byKey.values()) {
      if (stats.oldestMs > oldestRequestMs) {
        oldestRequestMs = stats.oldestMs;
      }
    }

    let circuitFailures = 0;
    let circuitOpen = false;
    for (const state of this.circuitBreakers.values()) {
      circuitFailures += state.failures;
      if (state.isOpen) circuitOpen = true;
    }

    const queueHealthy = this.queue.isHealthy();

    return {
      healthy: redisHealthy && queueHealthy && !circuitOpen,
      redis: {
        connected: redisStatus.connected,
        reconnectAttempts: redisStatus.reconnectAttempts,
      },
      queue: {
        healthy: queueHealthy,
        totalQueued: queueStats.totalQueued,
        oldestRequestMs,
      },
      circuitBreaker: {
        open: circuitOpen,
        failures: circuitFailures,
      },
    };
  }

  /**
   * Check if RunLimit is ready to accept requests
   */
  isReady(): boolean {
    return this.isConnected && !this.isShuttingDown;
  }
}

/**
 * Create a proxy wrapper for an LLM client
 * Returns a cleanup function to remove event listeners
 */
function createClientWrapper<T extends object>(
  runlimit: RunLimit,
  client: T,
  options: WrapperOptions
): () => void {
  const {
    provider,
    defaultPriority = PriorityEnum.NORMAL,
    maxRetries,
    onThrottled,
    onQueued,
    onDequeued,
    getModel,
    getEndpoint,
  } = options;

  // Track listeners for cleanup
  const listeners: Array<{ event: string; handler: Function }> = [];

  // Wire up callbacks
  if (onThrottled) {
    runlimit.on('throttled', onThrottled);
    listeners.push({ event: 'throttled', handler: onThrottled });
  }
  if (onQueued) {
    runlimit.on('queued', onQueued);
    listeners.push({ event: 'queued', handler: onQueued });
  }
  if (onDequeued) {
    runlimit.on('dequeued', onDequeued);
    listeners.push({ event: 'dequeued', handler: onDequeued });
  }

  // Create recursive proxy to intercept method calls
  function createProxy(target: unknown, path: string[] = []): unknown {
    if (typeof target !== 'object' || target === null) {
      return target;
    }

    return new Proxy(target as object, {
      get(obj, prop) {
        const value = (obj as Record<string | symbol, unknown>)[prop];

        // Skip non-string props and internal properties
        if (typeof prop !== 'string' || prop.startsWith('_')) {
          return value;
        }

        const newPath = [...path, prop];

        // If it's a function, wrap it
        if (typeof value === 'function') {
          return async function (this: unknown, ...args: unknown[]) {
            // Determine the throttle key
            const model = getModel
              ? getModel(args)
              : extractModelFromArgs(args, provider);
            const endpoint = getEndpoint
              ? getEndpoint(newPath)
              : newPath.join('.');

            const key: ThrottleKey = {
              provider,
              model: model || 'default',
              endpoint,
            };

            // Execute through RunLimit
            return runlimit.execute(
              key,
              () => (value as Function).apply(obj, args),
              {
                priority: defaultPriority,
                maxRetries,
                provider,
              }
            );
          };
        }

        // If it's an object, wrap it recursively
        if (typeof value === 'object' && value !== null) {
          return createProxy(value, newPath);
        }

        return value;
      },
    });
  }

  // Apply proxy to client
  const proxied = createProxy(client);
  Object.setPrototypeOf(client, Object.getPrototypeOf(proxied));
  Object.assign(client, proxied);

  // Return cleanup function
  return () => {
    for (const { event, handler } of listeners) {
      runlimit.off(event as keyof RunLimitEventMap, handler as any);
    }
  };
}

/**
 * Extract model from request arguments
 */
function extractModelFromArgs(args: unknown[], provider: Provider): string {
  if (args.length === 0) return 'unknown';

  const firstArg = args[0];
  if (typeof firstArg !== 'object' || firstArg === null) return 'unknown';

  const arg = firstArg as Record<string, unknown>;

  switch (provider) {
    case 'openai':
    case 'azure':
      // OpenAI/Azure: { model: 'gpt-4', ... }
      return (arg.model as string) || 'unknown';

    case 'gemini':
      // Gemini model is usually set at client creation
      // But some methods pass it
      return (arg.model as string) || 'default';

    default:
      return (arg.model as string) || 'unknown';
  }
}
