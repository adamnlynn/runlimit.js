/**
 * Tests for rate limit error parser
 */

import { describe, it, expect } from 'vitest';
import {
  parseRateLimitError,
  isRateLimitError,
  getRetryAfterSeconds,
} from '../src/utils/rateLimitParser';

describe('parseRateLimitError', () => {
  it('should detect rate limit by status code 429', () => {
    const error = { status: 429, message: 'Too many requests' };
    const result = parseRateLimitError(error);

    expect(result.isRateLimited).toBe(true);
    expect(result.message).toBe('Too many requests');
  });

  it('should detect rate limit by message content', () => {
    const error = { status: 400, message: 'Rate limit exceeded' };
    const result = parseRateLimitError(error);

    expect(result.isRateLimited).toBe(true);
  });

  it('should extract retry-after from headers', () => {
    const error = {
      status: 429,
      message: 'Rate limit exceeded',
      headers: { 'retry-after': '30' },
    };
    const result = parseRateLimitError(error);

    expect(result.isRateLimited).toBe(true);
    expect(result.retryAfterSeconds).toBe(30);
  });

  it('should parse retry-after from message', () => {
    const error = {
      status: 429,
      message: 'Please retry after 45 seconds',
    };
    const result = parseRateLimitError(error);

    expect(result.isRateLimited).toBe(true);
    expect(result.retryAfterSeconds).toBe(45);
  });

  it('should parse time strings like "1m30s"', () => {
    const error = {
      status: 429,
      message: 'Rate limit exceeded',
      headers: { 'x-ratelimit-reset-requests': '1m30s' },
    };
    const result = parseRateLimitError(error);

    expect(result.retryAfterSeconds).toBe(90);
  });

  it('should return default retry time when not specified', () => {
    const error = { status: 429, message: 'Rate limit exceeded' };
    const result = parseRateLimitError(error);

    expect(result.retryAfterSeconds).toBe(60); // Default
  });

  it('should handle non-rate-limit errors', () => {
    const error = { status: 500, message: 'Internal server error' };
    const result = parseRateLimitError(error);

    expect(result.isRateLimited).toBe(false);
    expect(result.retryAfterSeconds).toBe(0);
  });

  it('should handle null/undefined', () => {
    expect(parseRateLimitError(null).isRateLimited).toBe(false);
    expect(parseRateLimitError(undefined).isRateLimited).toBe(false);
  });

  it('should extract rate limit headers', () => {
    const error = {
      status: 429,
      message: 'Rate limit exceeded',
      headers: {
        'x-ratelimit-limit-requests': '100',
        'x-ratelimit-remaining-requests': '0',
        'x-ratelimit-reset-requests': '30s',
      },
    };
    const result = parseRateLimitError(error);

    expect(result.headers?.limit).toBe(100);
    expect(result.headers?.remaining).toBe(0);
    expect(result.headers?.reset).toBe(30);
  });
});

describe('isRateLimitError', () => {
  it('should return true for rate limit errors', () => {
    expect(isRateLimitError({ status: 429 })).toBe(true);
    expect(isRateLimitError({ message: 'rate limit exceeded' })).toBe(true);
  });

  it('should return false for non-rate-limit errors', () => {
    expect(isRateLimitError({ status: 500 })).toBe(false);
    expect(isRateLimitError({ message: 'Server error' })).toBe(false);
  });
});

describe('getRetryAfterSeconds', () => {
  it('should return retry seconds for rate limit errors', () => {
    const error = { status: 429, headers: { 'retry-after': '45' } };
    expect(getRetryAfterSeconds(error)).toBe(45);
  });

  it('should return 0 for non-rate-limit errors', () => {
    const error = { status: 500 };
    expect(getRetryAfterSeconds(error)).toBe(0);
  });
});
