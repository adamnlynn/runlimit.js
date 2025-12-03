/**
 * Metrics collector for tracking rate limit events and request statistics
 */

import type {
  ThrottleKey,
  MetricsSnapshot,
  KeyMetrics,
} from './types.js';
import { throttleKeyToString } from './RedisStore.js';

interface RequestTiming {
  startTime: number;
  endTime?: number;
  queueWaitMs?: number;
}

interface KeyStats {
  requests: number;
  successes: number;
  failures: number;
  rateLimits: number;
  totalResponseTimeMs: number;
  totalThrottleTimeMs: number;
  queueDepth: number;
}

export class MetricsCollector {
  private enabled: boolean;
  private keyStats: Map<string, KeyStats> = new Map();
  private activeRequests: Map<string, RequestTiming> = new Map();
  private globalStats = {
    totalRequests: 0,
    successfulRequests: 0,
    failedRequests: 0,
    rateLimitedRequests: 0,
    queuedRequests: 0,
    dequeuedRequests: 0,
    throttleEvents: 0,
    totalResponseTimeMs: 0,
    totalQueueWaitTimeMs: 0,
  };

  constructor(enabled = true) {
    this.enabled = enabled;
  }

  /**
   * Enable or disable metrics collection
   */
  setEnabled(enabled: boolean): void {
    this.enabled = enabled;
  }

  /**
   * Record that a request started
   */
  recordRequestStart(requestId: string, key: ThrottleKey): void {
    if (!this.enabled) return;

    this.activeRequests.set(requestId, { startTime: Date.now() });
    this.ensureKeyStats(key);

    const keyStr = throttleKeyToString(key);
    const stats = this.keyStats.get(keyStr)!;
    stats.requests++;
    this.globalStats.totalRequests++;
  }

  /**
   * Record that a request completed successfully
   */
  recordRequestSuccess(requestId: string, key: ThrottleKey): void {
    if (!this.enabled) return;

    const timing = this.activeRequests.get(requestId);
    if (timing) {
      timing.endTime = Date.now();
      const responseTime = timing.endTime - timing.startTime;

      const keyStr = throttleKeyToString(key);
      const stats = this.keyStats.get(keyStr);
      if (stats) {
        stats.successes++;
        stats.totalResponseTimeMs += responseTime;
      }

      this.globalStats.successfulRequests++;
      this.globalStats.totalResponseTimeMs += responseTime;
      this.activeRequests.delete(requestId);
    }
  }

  /**
   * Record that a request failed (non-rate-limit error)
   */
  recordRequestFailure(requestId: string, key: ThrottleKey): void {
    if (!this.enabled) return;

    const timing = this.activeRequests.get(requestId);
    if (timing) {
      const keyStr = throttleKeyToString(key);
      const stats = this.keyStats.get(keyStr);
      if (stats) {
        stats.failures++;
      }

      this.globalStats.failedRequests++;
      this.activeRequests.delete(requestId);
    }
  }

  /**
   * Record a rate limit event
   */
  recordRateLimit(key: ThrottleKey, throttleDurationMs: number): void {
    if (!this.enabled) return;

    this.ensureKeyStats(key);
    const keyStr = throttleKeyToString(key);
    const stats = this.keyStats.get(keyStr)!;

    stats.rateLimits++;
    stats.totalThrottleTimeMs += throttleDurationMs;

    this.globalStats.rateLimitedRequests++;
    this.globalStats.throttleEvents++;
  }

  /**
   * Record that a request was queued
   */
  recordQueued(requestId: string, key: ThrottleKey): void {
    if (!this.enabled) return;

    const timing = this.activeRequests.get(requestId);
    if (timing) {
      // Mark queue start time
      timing.queueWaitMs = 0;
    }

    const keyStr = throttleKeyToString(key);
    const stats = this.keyStats.get(keyStr);
    if (stats) {
      stats.queueDepth++;
    }

    this.globalStats.queuedRequests++;
  }

  /**
   * Record that a request was dequeued
   */
  recordDequeued(requestId: string, key: ThrottleKey, queueWaitMs: number): void {
    if (!this.enabled) return;

    const timing = this.activeRequests.get(requestId);
    if (timing) {
      timing.queueWaitMs = queueWaitMs;
    }

    const keyStr = throttleKeyToString(key);
    const stats = this.keyStats.get(keyStr);
    if (stats) {
      stats.queueDepth = Math.max(0, stats.queueDepth - 1);
    }

    this.globalStats.dequeuedRequests++;
    this.globalStats.totalQueueWaitTimeMs += queueWaitMs;
  }

  /**
   * Update queue depth for a key
   */
  updateQueueDepth(key: ThrottleKey, depth: number): void {
    if (!this.enabled) return;

    this.ensureKeyStats(key);
    const keyStr = throttleKeyToString(key);
    const stats = this.keyStats.get(keyStr)!;
    stats.queueDepth = depth;
  }

  /**
   * Get current metrics snapshot
   */
  getSnapshot(): MetricsSnapshot {
    const byKey = new Map<string, KeyMetrics>();

    for (const [keyStr, stats] of this.keyStats.entries()) {
      const parts = keyStr.split(':');
      const key: ThrottleKey = {
        provider: parts[0] as ThrottleKey['provider'],
        model: parts[1] || 'unknown',
        endpoint: parts.slice(2).join(':') || 'unknown',
      };

      byKey.set(keyStr, {
        key,
        requests: stats.requests,
        successes: stats.successes,
        failures: stats.failures,
        rateLimits: stats.rateLimits,
        avgResponseTimeMs:
          stats.successes > 0
            ? stats.totalResponseTimeMs / stats.successes
            : 0,
        currentQueueDepth: stats.queueDepth,
        totalThrottleTimeMs: stats.totalThrottleTimeMs,
      });
    }

    return {
      totalRequests: this.globalStats.totalRequests,
      successfulRequests: this.globalStats.successfulRequests,
      failedRequests: this.globalStats.failedRequests,
      rateLimitedRequests: this.globalStats.rateLimitedRequests,
      queuedRequests: this.globalStats.queuedRequests,
      dequeuedRequests: this.globalStats.dequeuedRequests,
      throttleEvents: this.globalStats.throttleEvents,
      avgResponseTimeMs:
        this.globalStats.successfulRequests > 0
          ? this.globalStats.totalResponseTimeMs /
            this.globalStats.successfulRequests
          : 0,
      avgQueueWaitTimeMs:
        this.globalStats.dequeuedRequests > 0
          ? this.globalStats.totalQueueWaitTimeMs /
            this.globalStats.dequeuedRequests
          : 0,
      byKey,
      timestamp: Date.now(),
    };
  }

  /**
   * Reset all metrics
   */
  reset(): void {
    this.keyStats.clear();
    this.activeRequests.clear();
    this.globalStats = {
      totalRequests: 0,
      successfulRequests: 0,
      failedRequests: 0,
      rateLimitedRequests: 0,
      queuedRequests: 0,
      dequeuedRequests: 0,
      throttleEvents: 0,
      totalResponseTimeMs: 0,
      totalQueueWaitTimeMs: 0,
    };
  }

  /**
   * Get metrics for a specific key
   */
  getKeyMetrics(key: ThrottleKey): KeyMetrics | undefined {
    const keyStr = throttleKeyToString(key);
    const stats = this.keyStats.get(keyStr);

    if (!stats) return undefined;

    return {
      key,
      requests: stats.requests,
      successes: stats.successes,
      failures: stats.failures,
      rateLimits: stats.rateLimits,
      avgResponseTimeMs:
        stats.successes > 0 ? stats.totalResponseTimeMs / stats.successes : 0,
      currentQueueDepth: stats.queueDepth,
      totalThrottleTimeMs: stats.totalThrottleTimeMs,
    };
  }

  /**
   * Ensure key stats exist
   */
  private ensureKeyStats(key: ThrottleKey): void {
    const keyStr = throttleKeyToString(key);
    if (!this.keyStats.has(keyStr)) {
      this.keyStats.set(keyStr, {
        requests: 0,
        successes: 0,
        failures: 0,
        rateLimits: 0,
        totalResponseTimeMs: 0,
        totalThrottleTimeMs: 0,
        queueDepth: 0,
      });
    }
  }
}
