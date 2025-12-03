/**
 * Tests for PriorityQueue
 */

import { describe, it, expect, beforeEach } from 'vitest';
import { PriorityQueue } from '../src/PriorityQueue';
import { Priority } from '../src/types';

describe('PriorityQueue', () => {
  let queue: PriorityQueue;

  beforeEach(() => {
    queue = new PriorityQueue();
  });

  const createKey = (model: string) => ({
    provider: 'openai' as const,
    model,
    endpoint: 'test',
  });

  describe('enqueue', () => {
    it('should add requests to the queue', async () => {
      const key = createKey('gpt-4');
      const execute = () => Promise.resolve('result');

      // This returns a promise that will resolve when the request is processed
      const promise = queue.enqueue(key, execute, Priority.NORMAL, 3);

      expect(queue.getDepth(key)).toBe(1);

      // Manually dequeue and execute to resolve the promise
      const request = queue.dequeue(key);
      expect(request).toBeDefined();
      
      const result = await request!.execute();
      request!.resolve(result);

      await expect(promise).resolves.toBe('result');
    });

    it('should order by priority (higher first)', () => {
      const key = createKey('gpt-4');

      queue.enqueue(key, () => Promise.resolve('low'), Priority.LOW, 1);
      queue.enqueue(key, () => Promise.resolve('high'), Priority.HIGH, 1);
      queue.enqueue(key, () => Promise.resolve('normal'), Priority.NORMAL, 1);
      queue.enqueue(key, () => Promise.resolve('critical'), Priority.CRITICAL, 1);

      expect(queue.getDepth(key)).toBe(4);

      // Should dequeue in priority order
      const first = queue.dequeue(key);
      const second = queue.dequeue(key);
      const third = queue.dequeue(key);
      const fourth = queue.dequeue(key);

      expect(first?.priority).toBe(Priority.CRITICAL);
      expect(second?.priority).toBe(Priority.HIGH);
      expect(third?.priority).toBe(Priority.NORMAL);
      expect(fourth?.priority).toBe(Priority.LOW);
    });

    it('should maintain FIFO order within same priority', () => {
      const key = createKey('gpt-4');

      queue.enqueue(key, () => Promise.resolve('first'), Priority.NORMAL, 1);
      queue.enqueue(key, () => Promise.resolve('second'), Priority.NORMAL, 1);
      queue.enqueue(key, () => Promise.resolve('third'), Priority.NORMAL, 1);

      const results: string[] = [];
      while (queue.getDepth(key) > 0) {
        const req = queue.dequeue(key);
        if (req) {
          req.execute().then(r => results.push(r as string));
        }
      }

      // Wait for promises
      return new Promise(resolve => setTimeout(resolve, 10)).then(() => {
        expect(results).toEqual(['first', 'second', 'third']);
      });
    });
  });

  describe('dequeue', () => {
    it('should return undefined for empty queue', () => {
      const key = createKey('gpt-4');
      expect(queue.dequeue(key)).toBeUndefined();
    });

    it('should remove request from queue', () => {
      const key = createKey('gpt-4');
      queue.enqueue(key, () => Promise.resolve('test'), Priority.NORMAL, 1);

      expect(queue.getDepth(key)).toBe(1);
      queue.dequeue(key);
      expect(queue.getDepth(key)).toBe(0);
    });
  });

  describe('getDepth', () => {
    it('should return 0 for non-existent key', () => {
      expect(queue.getDepth(createKey('unknown'))).toBe(0);
    });

    it('should return correct depth', () => {
      const key = createKey('gpt-4');
      
      queue.enqueue(key, () => Promise.resolve(1), Priority.NORMAL, 1);
      queue.enqueue(key, () => Promise.resolve(2), Priority.NORMAL, 1);
      queue.enqueue(key, () => Promise.resolve(3), Priority.NORMAL, 1);

      expect(queue.getDepth(key)).toBe(3);
    });
  });

  describe('getTotalDepth', () => {
    it('should return total across all keys', () => {
      const key1 = createKey('gpt-4');
      const key2 = createKey('gpt-3.5');

      queue.enqueue(key1, () => Promise.resolve(1), Priority.NORMAL, 1);
      queue.enqueue(key1, () => Promise.resolve(2), Priority.NORMAL, 1);
      queue.enqueue(key2, () => Promise.resolve(3), Priority.NORMAL, 1);

      expect(queue.getTotalDepth()).toBe(3);
    });
  });

  describe('rejectAll', () => {
    it('should reject all requests for a key', async () => {
      const key = createKey('gpt-4');
      const error = new Error('Test error');

      const promise1 = queue.enqueue(key, () => Promise.resolve(1), Priority.NORMAL, 1);
      const promise2 = queue.enqueue(key, () => Promise.resolve(2), Priority.NORMAL, 1);

      queue.rejectAll(key, error);

      await expect(promise1).rejects.toThrow('Test error');
      await expect(promise2).rejects.toThrow('Test error');
      expect(queue.getDepth(key)).toBe(0);
    });
  });

  describe('updatePriority', () => {
    it('should update request priority', () => {
      const key = createKey('gpt-4');

      queue.enqueue(key, () => Promise.resolve('low'), Priority.LOW, 1);
      const requests = queue.getAll(key);
      const requestId = requests[0]?.id;

      expect(requestId).toBeDefined();
      
      const updated = queue.updatePriority(requestId!, Priority.CRITICAL);
      expect(updated).toBe(true);

      const req = queue.peek(key);
      expect(req?.priority).toBe(Priority.CRITICAL);
    });
  });

  describe('getStats', () => {
    it('should return queue statistics', () => {
      const key1 = createKey('gpt-4');
      const key2 = createKey('gpt-3.5');

      queue.enqueue(key1, () => Promise.resolve(1), Priority.NORMAL, 1);
      queue.enqueue(key1, () => Promise.resolve(2), Priority.NORMAL, 1);
      queue.enqueue(key2, () => Promise.resolve(3), Priority.NORMAL, 1);

      const stats = queue.getStats();
      
      expect(stats.totalQueued).toBe(3);
      expect(stats.byKey.size).toBe(2);
    });
  });
});
