/**
 * Rate limit error parsing utilities for different LLM providers
 */

import type { RateLimitInfo, Provider } from '../types.js';

// Default retry time if we can't parse it
const DEFAULT_RETRY_SECONDS = 60;

/**
 * Parse rate limit information from an error
 */
export function parseRateLimitError(
  error: unknown,
  provider?: Provider
): RateLimitInfo {
  // Not an error object
  if (!error || typeof error !== 'object') {
    return {
      isRateLimited: false,
      retryAfterSeconds: 0,
      message: String(error),
    };
  }

  const err = error as Record<string, unknown>;

  // Check for HTTP status code 429
  const status =
    (err.status as number) ||
    (err.statusCode as number) ||
    ((err.response as Record<string, unknown>)?.status as number);

  const isRateLimited = status === 429 || isRateLimitErrorByMessage(err);

  if (!isRateLimited) {
    return {
      isRateLimited: false,
      retryAfterSeconds: 0,
      message: (err.message as string) || String(error),
      statusCode: status,
    };
  }

  // Try to extract retry-after from various sources
  let retryAfterSeconds = extractRetryAfter(err);

  // Provider-specific parsing
  if (provider) {
    retryAfterSeconds =
      parseProviderSpecific(err, provider) || retryAfterSeconds;
  }

  // Extract headers if available
  const headers = extractRateLimitHeaders(err);

  return {
    isRateLimited: true,
    retryAfterSeconds: retryAfterSeconds || DEFAULT_RETRY_SECONDS,
    message: (err.message as string) || 'Rate limit exceeded',
    statusCode: status,
    headers,
  };
}

/**
 * Check if error message indicates rate limiting
 */
function isRateLimitErrorByMessage(err: Record<string, unknown>): boolean {
  const message = ((err.message as string) || '').toLowerCase();
  const errorType = ((err.type as string) || '').toLowerCase();
  const code = ((err.code as string) || '').toLowerCase();

  const rateLimitPatterns = [
    'rate limit',
    'rate_limit',
    'ratelimit',
    'too many requests',
    'quota exceeded',
    'requests per minute',
    'tokens per minute',
    'resource exhausted',
    '429',
  ];

  return rateLimitPatterns.some(
    (pattern) =>
      message.includes(pattern) ||
      errorType.includes(pattern) ||
      code.includes(pattern)
  );
}

/**
 * Extract retry-after value from error object
 */
function extractRetryAfter(err: Record<string, unknown>): number | null {
  // Direct retry-after property
  if (typeof err.retryAfter === 'number') {
    return err.retryAfter;
  }

  // From headers
  const headers =
    (err.headers as Record<string, string>) ||
    ((err.response as Record<string, unknown>)?.headers as Record<
      string,
      string
    >);

  if (headers) {
    // Standard retry-after header
    const retryAfter =
      headers['retry-after'] ||
      headers['Retry-After'] ||
      headers['x-retry-after'];

    if (retryAfter) {
      const parsed = parseFloat(retryAfter);
      if (!isNaN(parsed)) {
        // Could be seconds or a date
        if (parsed > 1000000000) {
          // Looks like a timestamp
          return Math.ceil((parsed * 1000 - Date.now()) / 1000);
        }
        return Math.ceil(parsed);
      }
    }

    // OpenAI specific
    const resetMs = headers['x-ratelimit-reset-requests'];
    if (resetMs) {
      return parseTimeString(resetMs);
    }

    const resetTokens = headers['x-ratelimit-reset-tokens'];
    if (resetTokens) {
      return parseTimeString(resetTokens);
    }
  }

  // From error message - try to parse "Please retry after X seconds"
  const message = (err.message as string) || '';
  const match = message.match(
    /retry\s*(?:after|in)\s*(\d+(?:\.\d+)?)\s*(?:seconds?|s)/i
  );
  if (match) {
    return Math.ceil(parseFloat(match[1]));
  }

  // Try to parse "Please try again in Xms" or "Xm Ys"
  const msMatch = message.match(/(\d+)\s*ms/i);
  if (msMatch) {
    return Math.ceil(parseInt(msMatch[1], 10) / 1000);
  }

  const timeMatch = message.match(/(\d+)m\s*(\d+(?:\.\d+)?)s/i);
  if (timeMatch) {
    return Math.ceil(
      parseInt(timeMatch[1], 10) * 60 + parseFloat(timeMatch[2])
    );
  }

  return null;
}

/**
 * Parse time strings like "1m30s" or "90s" or "1500ms"
 */
function parseTimeString(timeStr: string): number {
  const str = timeStr.toLowerCase().trim();

  // Milliseconds
  const msMatch = str.match(/^(\d+)ms$/);
  if (msMatch) {
    return Math.ceil(parseInt(msMatch[1], 10) / 1000);
  }

  // Pure seconds
  const secMatch = str.match(/^(\d+(?:\.\d+)?)s?$/);
  if (secMatch) {
    return Math.ceil(parseFloat(secMatch[1]));
  }

  // Minutes and seconds
  const minSecMatch = str.match(/(\d+)m\s*(\d+(?:\.\d+)?)?s?/);
  if (minSecMatch) {
    const minutes = parseInt(minSecMatch[1], 10);
    const seconds = minSecMatch[2] ? parseFloat(minSecMatch[2]) : 0;
    return Math.ceil(minutes * 60 + seconds);
  }

  // Just minutes
  const minMatch = str.match(/^(\d+)m$/);
  if (minMatch) {
    return parseInt(minMatch[1], 10) * 60;
  }

  return DEFAULT_RETRY_SECONDS;
}

/**
 * Provider-specific error parsing
 */
function parseProviderSpecific(
  err: Record<string, unknown>,
  provider: Provider
): number | null {
  switch (provider) {
    case 'openai':
      return parseOpenAIError(err);
    case 'azure':
      return parseAzureError(err);
    case 'gemini':
      return parseGeminiError(err);
    default:
      return null;
  }
}

/**
 * Parse OpenAI-specific error
 */
function parseOpenAIError(err: Record<string, unknown>): number | null {
  // OpenAI SDK wraps the error
  const apiError = err.error as Record<string, unknown>;
  if (apiError?.message) {
    const message = apiError.message as string;
    const match = message.match(
      /Please retry after (\d+) seconds?|try again in (\d+)s/i
    );
    if (match) {
      return parseInt(match[1] || match[2], 10);
    }
  }

  // Check for rate limit type
  if (
    err.type === 'rate_limit_error' ||
    err.code === 'rate_limit_exceeded'
  ) {
    // OpenAI typically uses 60s cooldown
    return extractRetryAfter(err) || 60;
  }

  return null;
}

/**
 * Parse Azure OpenAI-specific error
 */
function parseAzureError(err: Record<string, unknown>): number | null {
  // Azure returns retry-after in headers
  const headers = err.headers as Record<string, string>;
  if (headers?.['retry-after-ms']) {
    return Math.ceil(parseInt(headers['retry-after-ms'], 10) / 1000);
  }

  // Azure also has specific error codes
  const code = (err.code as string) || '';
  if (code === '429' || code === 'TooManyRequests') {
    return extractRetryAfter(err) || 60;
  }

  return null;
}

/**
 * Parse Google Gemini-specific error
 */
function parseGeminiError(err: Record<string, unknown>): number | null {
  // Gemini uses RESOURCE_EXHAUSTED status
  const status = err.status as string;
  if (status === 'RESOURCE_EXHAUSTED') {
    // Gemini typically requires longer cooldown
    return extractRetryAfter(err) || 60;
  }

  // Check for quota errors
  const message = (err.message as string) || '';
  if (message.includes('quota') || message.includes('RESOURCE_EXHAUSTED')) {
    const match = message.match(/(\d+)\s*seconds?/i);
    if (match) {
      return parseInt(match[1], 10);
    }
    return 60;
  }

  return null;
}

/**
 * Extract rate limit headers
 */
function extractRateLimitHeaders(
  err: Record<string, unknown>
): RateLimitInfo['headers'] | undefined {
  const headers =
    (err.headers as Record<string, string>) ||
    ((err.response as Record<string, unknown>)?.headers as Record<
      string,
      string
    >);

  if (!headers) return undefined;

  const result: RateLimitInfo['headers'] = {};

  // OpenAI style headers
  const limit =
    headers['x-ratelimit-limit-requests'] ||
    headers['x-ratelimit-limit-tokens'];
  const remaining =
    headers['x-ratelimit-remaining-requests'] ||
    headers['x-ratelimit-remaining-tokens'];
  const reset =
    headers['x-ratelimit-reset-requests'] ||
    headers['x-ratelimit-reset-tokens'];

  if (limit) result.limit = parseInt(limit, 10);
  if (remaining) result.remaining = parseInt(remaining, 10);
  if (reset) result.reset = parseTimeString(reset);

  return Object.keys(result).length > 0 ? result : undefined;
}

/**
 * Check if an error is a rate limit error
 */
export function isRateLimitError(error: unknown): boolean {
  return parseRateLimitError(error).isRateLimited;
}

/**
 * Get retry-after seconds from an error
 */
export function getRetryAfterSeconds(
  error: unknown,
  provider?: Provider
): number {
  const info = parseRateLimitError(error, provider);
  return info.isRateLimited ? info.retryAfterSeconds : 0;
}
