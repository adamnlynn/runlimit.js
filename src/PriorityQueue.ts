/**
 * Priority queue for managing throttled requests
 * Enterprise-grade implementation with:
 * - Request timeouts to prevent indefinite waiting
 * - Maximum queue size with backpressure
 * - Memory-efficient cleanup
 * - Comprehensive error handling
 */

import type {
  QueuedRequest,
  ThrottleKey,
  Priority,
  QueueInfo,
} from './types.js';
import { throttleKeyToString } from './RedisStore.js';

const DEFAULT_REQUEST_TIMEOUT_MS = 300000; // 5 minutes
const DEFAULT_MAX_QUEUE_SIZE = 10000;
const DEFAULT_MAX_QUEUE_SIZE_PER_KEY = 1000;

/**
 * Generate unique request ID with better uniqueness guarantee
 */
function generateId(): string {
  const timestamp = Date.now().toString(36);
  const random = Math.random().toString(36).substring(2, 11);
  const counter = (generateId.counter = (generateId.counter || 0) + 1).toString(36);
  return `${timestamp}-${random}-${counter}`;
}
generateId.counter = 0;

/**
 * Error thrown when queue is full
 */
export class QueueFullError extends Error {
  constructor(
    public readonly key: ThrottleKey,
    public readonly currentSize: number,
    public readonly maxSize: number
  ) {
    super(`Queue is full for ${throttleKeyToString(key)}: ${currentSize}/${maxSize}`);
    this.name = 'QueueFullError';
  }
}

/**
 * Error thrown when request times out in queue
 */
export class QueueTimeoutError extends Error {
  constructor(
    public readonly requestId: string,
    public readonly key: ThrottleKey,
    public readonly waitedMs: number
  ) {
    super(`Request ${requestId} timed out after ${waitedMs}ms in queue for ${throttleKeyToString(key)}`);
    this.name = 'QueueTimeoutError';
  }
}

export interface PriorityQueueConfig {
  /** Maximum total queue size across all keys */
  maxQueueSize?: number;
  /** Maximum queue size per key */
  maxQueueSizePerKey?: number;
  /** Default timeout for queued requests (ms) */
  defaultTimeoutMs?: number;
}

/**
 * Priority queue that manages requests per throttle key
 */
export class PriorityQueue {
  // Map of throttle key string -> array of queued requests (sorted by priority)
  // Using 'any' for internal storage to allow type-erased storage of generic requests
  // eslint-disable-next-line @typescript-eslint/no-explicit-any
  private queues: Map<string, QueuedRequest<any>[]> = new Map();

  // Global request map for quick lookup
  // eslint-disable-next-line @typescript-eslint/no-explicit-any
  private requests: Map<string, QueuedRequest<any>> = new Map();

  // Timeout timers for each request
  private timeoutTimers: Map<string, NodeJS.Timeout> = new Map();

  // Event handlers
  private onQueuedHandlers: Set<(info: QueueInfo) => void> = new Set();
  private onDequeuedHandlers: Set<(info: QueueInfo) => void> = new Set();
  private onTimeoutHandlers: Set<(requestId: string, key: ThrottleKey) => void> = new Set();

  // Configuration
  private readonly maxQueueSize: number;
  private readonly maxQueueSizePerKey: number;
  private readonly defaultTimeoutMs: number;

  // Statistics
  private stats = {
    totalEnqueued: 0,
    totalDequeued: 0,
    totalTimedOut: 0,
    totalRejected: 0,
  };


  constructor(config: PriorityQueueConfig = {}) {
    this.maxQueueSize = config.maxQueueSize ?? DEFAULT_MAX_QUEUE_SIZE;
    this.maxQueueSizePerKey = config.maxQueueSizePerKey ?? DEFAULT_MAX_QUEUE_SIZE_PER_KEY;
    this.defaultTimeoutMs = config.defaultTimeoutMs ?? DEFAULT_REQUEST_TIMEOUT_MS;
  }

  /**
   * Add a request to the queue
   * @throws QueueFullError if queue is at capacity
   */
  enqueue<T>(
    key: ThrottleKey,
    execute: () => Promise<T>,
    priority: Priority,
    maxRetries: number,
    timeoutMs?: number
  ): Promise<T> {
    const keyStr = throttleKeyToString(key);

    // Check global queue size
    if (this.requests.size >= this.maxQueueSize) {
      this.stats.totalRejected++;
      throw new QueueFullError(key, this.requests.size, this.maxQueueSize);
    }

    // Check per-key queue size
    const existingQueue = this.queues.get(keyStr);
    if (existingQueue && existingQueue.length >= this.maxQueueSizePerKey) {
      this.stats.totalRejected++;
      throw new QueueFullError(key, existingQueue.length, this.maxQueueSizePerKey);
    }

    return new Promise<T>((resolve, reject) => {
      const request: QueuedRequest<T> = {
        id: generateId(),
        key,
        priority,
        execute,
        resolve: resolve as (value: unknown) => void,
        reject,
        queuedAt: Date.now(),
        retryCount: 0,
        maxRetries,
      };

      // Get or create queue for this key
      let queue = this.queues.get(keyStr);
      if (!queue) {
        queue = [];
        this.queues.set(keyStr, queue);
      }

      // Insert in priority order (higher priority first)
      // Also consider FIFO within same priority (stable sort)
      let insertIndex = queue.length;
      for (let i = 0; i < queue.length; i++) {
        if (queue[i].priority < priority) {
          insertIndex = i;
          break;
        }
      }
      queue.splice(insertIndex, 0, request);

      // Add to global map
      this.requests.set(request.id, request);
      this.stats.totalEnqueued++;

      // Set up timeout
      const actualTimeout = timeoutMs ?? this.defaultTimeoutMs;
      if (actualTimeout > 0) {
        const timer = setTimeout(() => {
          this.handleTimeout(request.id);
        }, actualTimeout);
        this.timeoutTimers.set(request.id, timer);
      }

      // Notify handlers
      const info = this.buildQueueInfo(request as QueuedRequest<unknown>, queue);
      for (const handler of this.onQueuedHandlers) {
        try {
          handler(info);
        } catch {
          // Ignore handler errors
        }
      }
    });
  }

  /**
   * Handle request timeout
   */
  private handleTimeout(requestId: string): void {
    const request = this.requests.get(requestId);
    if (!request) return;

    const waitedMs = Date.now() - request.queuedAt;
    this.stats.totalTimedOut++;

    // Remove from queue
    this.removeFromQueue(requestId);

    // Clear timeout timer
    this.timeoutTimers.delete(requestId);

    // Notify timeout handlers
    for (const handler of this.onTimeoutHandlers) {
      try {
        handler(requestId, request.key);
      } catch {
        // Ignore handler errors
      }
    }

    // Reject the request
    request.reject(new QueueTimeoutError(requestId, request.key, waitedMs));
  }

  /**
   * Remove a request from its queue (internal helper)
   */
  private removeFromQueue(requestId: string): boolean {
    const request = this.requests.get(requestId);
    if (!request) return false;

    const keyStr = throttleKeyToString(request.key);
    const queue = this.queues.get(keyStr);

    if (queue) {
      const index = queue.findIndex((r) => r.id === requestId);
      if (index !== -1) {
        queue.splice(index, 1);
        this.requests.delete(requestId);

        // Clear timeout timer
        const timer = this.timeoutTimers.get(requestId);
        if (timer) {
          clearTimeout(timer);
          this.timeoutTimers.delete(requestId);
        }

        // Clean up empty queue
        if (queue.length === 0) {
          this.queues.delete(keyStr);
        }

        return true;
      }
    }

    return false;
  }

  /**
   * Get the next request to process for a key (without removing)
   */
  peek(key: ThrottleKey): QueuedRequest | undefined {
    const keyStr = throttleKeyToString(key);
    const queue = this.queues.get(keyStr);
    return queue?.[0];
  }

  /**
   * Remove and return the next request for a key
   */
  dequeue(key: ThrottleKey): QueuedRequest | undefined {
    const keyStr = throttleKeyToString(key);
    const queue = this.queues.get(keyStr);

    if (!queue || queue.length === 0) {
      return undefined;
    }

    const request = queue.shift()!;
    this.requests.delete(request.id);
    this.stats.totalDequeued++;

    // Clear timeout timer
    const timer = this.timeoutTimers.get(request.id);
    if (timer) {
      clearTimeout(timer);
      this.timeoutTimers.delete(request.id);
    }

    // Clean up empty queue
    if (queue.length === 0) {
      this.queues.delete(keyStr);
    }

    // Notify handlers
    const info = this.buildQueueInfo(request, queue);
    for (const handler of this.onDequeuedHandlers) {
      try {
        handler(info);
      } catch {
        // Ignore handler errors
      }
    }

    return request;
  }

  /**
   * Get all pending requests for a key
   */
  getAll(key: ThrottleKey): QueuedRequest[] {
    const keyStr = throttleKeyToString(key);
    return [...(this.queues.get(keyStr) || [])]; // Return copy
  }

  /**
   * Get queue depth for a key
   */
  getDepth(key: ThrottleKey): number {
    const keyStr = throttleKeyToString(key);
    return this.queues.get(keyStr)?.length || 0;
  }

  /**
   * Get total number of queued requests across all keys
   */
  getTotalDepth(): number {
    return this.requests.size;
  }

  /**
   * Get all keys that have queued requests
   */
  getActiveKeys(): ThrottleKey[] {
    const keys: ThrottleKey[] = [];
    for (const queue of this.queues.values()) {
      if (queue.length > 0 && queue[0]) {
        keys.push({ ...queue[0].key }); // Return copy
      }
    }
    return keys;
  }

  /**
   * Remove a specific request by ID
   */
  remove(requestId: string): boolean {
    const removed = this.removeFromQueue(requestId);
    if (removed) {
      this.stats.totalDequeued++;
    }
    return removed;
  }

  /**
   * Reject all requests for a key with an error
   */
  rejectAll(key: ThrottleKey, error: Error): number {
    const keyStr = throttleKeyToString(key);
    const queue = this.queues.get(keyStr);

    if (!queue) return 0;

    let count = 0;
    for (const request of queue) {
      // Clear timeout timer
      const timer = this.timeoutTimers.get(request.id);
      if (timer) {
        clearTimeout(timer);
        this.timeoutTimers.delete(request.id);
      }

      this.requests.delete(request.id);
      request.reject(error);
      count++;
    }

    this.queues.delete(keyStr);
    return count;
  }

  /**
   * Reject all requests across all keys
   */
  rejectAllGlobal(error: Error): number {
    let count = 0;

    // Clear all timeout timers
    for (const timer of this.timeoutTimers.values()) {
      clearTimeout(timer);
    }
    this.timeoutTimers.clear();

    for (const queue of this.queues.values()) {
      for (const request of queue) {
        this.requests.delete(request.id);
        request.reject(error);
        count++;
      }
    }

    this.queues.clear();
    return count;
  }

  /**
   * Get position of a request in its queue
   */
  getPosition(requestId: string): number {
    const request = this.requests.get(requestId);
    if (!request) return -1;

    const keyStr = throttleKeyToString(request.key);
    const queue = this.queues.get(keyStr);

    if (!queue) return -1;

    return queue.findIndex((r) => r.id === requestId);
  }

  /**
   * Update priority of a request
   */
  updatePriority(requestId: string, newPriority: Priority): boolean {
    const request = this.requests.get(requestId);
    if (!request) return false;

    const keyStr = throttleKeyToString(request.key);
    const queue = this.queues.get(keyStr);

    if (!queue) return false;

    // Remove from current position
    const index = queue.findIndex((r) => r.id === requestId);
    if (index === -1) return false;

    queue.splice(index, 1);

    // Update priority and reinsert
    request.priority = newPriority;

    let insertIndex = queue.length;
    for (let i = 0; i < queue.length; i++) {
      if (queue[i].priority < newPriority) {
        insertIndex = i;
        break;
      }
    }
    queue.splice(insertIndex, 0, request);

    return true;
  }

  /**
   * Subscribe to queue events
   */
  onQueued(handler: (info: QueueInfo) => void): () => void {
    this.onQueuedHandlers.add(handler);
    return () => this.onQueuedHandlers.delete(handler);
  }

  onDequeued(handler: (info: QueueInfo) => void): () => void {
    this.onDequeuedHandlers.add(handler);
    return () => this.onDequeuedHandlers.delete(handler);
  }

  onTimeout(handler: (requestId: string, key: ThrottleKey) => void): () => void {
    this.onTimeoutHandlers.add(handler);
    return () => this.onTimeoutHandlers.delete(handler);
  }

  /**
   * Build queue info object
   */
  private buildQueueInfo(
    request: QueuedRequest,
    queue: QueuedRequest[]
  ): QueueInfo {
    const position = queue.findIndex((r) => r.id === request.id);
    return {
      requestId: request.id,
      key: { ...request.key }, // Return copy
      priority: request.priority,
      position: position === -1 ? queue.length : position,
      estimatedWaitMs: 0, // Will be updated by RunLimit with actual throttle info
    };
  }

  /**
   * Increment retry count for a request
   */
  incrementRetry(requestId: string): number {
    const request = this.requests.get(requestId);
    if (request) {
      request.retryCount++;
      return request.retryCount;
    }
    return 0;
  }

  /**
   * Check if request has exceeded max retries
   */
  hasExceededRetries(requestId: string): boolean {
    const request = this.requests.get(requestId);
    if (!request) return true;
    return request.retryCount >= request.maxRetries;
  }

  /**
   * Get request by ID
   */
  getRequest(requestId: string): QueuedRequest | undefined {
    const request = this.requests.get(requestId);
    return request ? { ...request } : undefined; // Return copy
  }

  /**
   * Get queue statistics
   */
  getStats(): {
    totalQueued: number;
    totalEnqueued: number;
    totalDequeued: number;
    totalTimedOut: number;
    totalRejected: number;
    byKey: Map<string, { depth: number; avgWaitMs: number; oldestMs: number }>;
  } {
    const now = Date.now();
    const byKey = new Map<string, { depth: number; avgWaitMs: number; oldestMs: number }>();

    for (const [keyStr, queue] of this.queues.entries()) {
      if (queue.length === 0) continue;

      const totalWait = queue.reduce((sum, r) => sum + (now - r.queuedAt), 0);
      const oldestMs = now - queue[0].queuedAt;

      byKey.set(keyStr, {
        depth: queue.length,
        avgWaitMs: totalWait / queue.length,
        oldestMs,
      });
    }

    return {
      totalQueued: this.requests.size,
      totalEnqueued: this.stats.totalEnqueued,
      totalDequeued: this.stats.totalDequeued,
      totalTimedOut: this.stats.totalTimedOut,
      totalRejected: this.stats.totalRejected,
      byKey,
    };
  }

  /**
   * Check if queue is healthy (not backed up)
   */
  isHealthy(maxAgeMs: number = 60000): boolean {
    const now = Date.now();

    for (const queue of this.queues.values()) {
      if (queue.length > 0) {
        const oldestAge = now - queue[0].queuedAt;
        if (oldestAge > maxAgeMs) {
          return false;
        }
      }
    }

    return true;
  }

  /**
   * Clean up resources
   */
  destroy(): void {
    // Clear all timeout timers
    for (const timer of this.timeoutTimers.values()) {
      clearTimeout(timer);
    }
    this.timeoutTimers.clear();

    // Clear all handlers
    this.onQueuedHandlers.clear();
    this.onDequeuedHandlers.clear();
    this.onTimeoutHandlers.clear();

    // Clear all queues (without rejecting - they're orphaned)
    this.queues.clear();
    this.requests.clear();
  }
}
