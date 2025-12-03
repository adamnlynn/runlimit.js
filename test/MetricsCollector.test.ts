/**
 * Tests for MetricsCollector
 */

import { describe, it, expect, beforeEach } from 'vitest';
import { MetricsCollector } from '../src/MetricsCollector';

describe('MetricsCollector', () => {
  let metrics: MetricsCollector;

  const createKey = (model: string) => ({
    provider: 'openai' as const,
    model,
    endpoint: 'test',
  });

  beforeEach(() => {
    metrics = new MetricsCollector(true);
  });

  describe('request tracking', () => {
    it('should record request start', () => {
      const key = createKey('gpt-4');
      metrics.recordRequestStart('req-1', key);

      const snapshot = metrics.getSnapshot();
      expect(snapshot.totalRequests).toBe(1);
    });

    it('should record request success', () => {
      const key = createKey('gpt-4');
      metrics.recordRequestStart('req-1', key);
      metrics.recordRequestSuccess('req-1', key);

      const snapshot = metrics.getSnapshot();
      expect(snapshot.successfulRequests).toBe(1);
    });

    it('should record request failure', () => {
      const key = createKey('gpt-4');
      metrics.recordRequestStart('req-1', key);
      metrics.recordRequestFailure('req-1', key);

      const snapshot = metrics.getSnapshot();
      expect(snapshot.failedRequests).toBe(1);
    });

    it('should track average response time', async () => {
      const key = createKey('gpt-4');
      
      metrics.recordRequestStart('req-1', key);
      await new Promise(r => setTimeout(r, 50));
      metrics.recordRequestSuccess('req-1', key);

      const snapshot = metrics.getSnapshot();
      expect(snapshot.avgResponseTimeMs).toBeGreaterThan(40);
    });
  });

  describe('rate limit tracking', () => {
    it('should record rate limit events', () => {
      const key = createKey('gpt-4');
      metrics.recordRateLimit(key, 5000);

      const snapshot = metrics.getSnapshot();
      expect(snapshot.rateLimitedRequests).toBe(1);
      expect(snapshot.throttleEvents).toBe(1);
    });
  });

  describe('queue tracking', () => {
    it('should track queued requests', () => {
      const key = createKey('gpt-4');
      metrics.recordRequestStart('req-1', key);
      metrics.recordQueued('req-1', key);

      const snapshot = metrics.getSnapshot();
      expect(snapshot.queuedRequests).toBe(1);
    });

    it('should track dequeued requests', () => {
      const key = createKey('gpt-4');
      metrics.recordRequestStart('req-1', key);
      metrics.recordQueued('req-1', key);
      metrics.recordDequeued('req-1', key, 1000);

      const snapshot = metrics.getSnapshot();
      expect(snapshot.dequeuedRequests).toBe(1);
      expect(snapshot.avgQueueWaitTimeMs).toBe(1000);
    });
  });

  describe('per-key metrics', () => {
    it('should track metrics per key', () => {
      const key1 = createKey('gpt-4');
      const key2 = createKey('gpt-3.5');

      metrics.recordRequestStart('req-1', key1);
      metrics.recordRequestSuccess('req-1', key1);
      metrics.recordRequestStart('req-2', key2);
      metrics.recordRequestFailure('req-2', key2);

      const keyMetrics1 = metrics.getKeyMetrics(key1);
      const keyMetrics2 = metrics.getKeyMetrics(key2);

      expect(keyMetrics1?.successes).toBe(1);
      expect(keyMetrics1?.failures).toBe(0);
      expect(keyMetrics2?.successes).toBe(0);
      expect(keyMetrics2?.failures).toBe(1);
    });
  });

  describe('reset', () => {
    it('should reset all metrics', () => {
      const key = createKey('gpt-4');
      metrics.recordRequestStart('req-1', key);
      metrics.recordRequestSuccess('req-1', key);
      metrics.recordRateLimit(key, 5000);

      metrics.reset();

      const snapshot = metrics.getSnapshot();
      expect(snapshot.totalRequests).toBe(0);
      expect(snapshot.successfulRequests).toBe(0);
      expect(snapshot.throttleEvents).toBe(0);
    });
  });

  describe('enabled/disabled', () => {
    it('should not collect when disabled', () => {
      metrics.setEnabled(false);
      
      const key = createKey('gpt-4');
      metrics.recordRequestStart('req-1', key);
      metrics.recordRequestSuccess('req-1', key);

      const snapshot = metrics.getSnapshot();
      expect(snapshot.totalRequests).toBe(0);
    });
  });
});
