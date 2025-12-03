/**
 * Core types for runlimit
 */

import type { Redis, RedisOptions } from 'ioredis';

/** Supported LLM providers */
export type Provider = 'openai' | 'azure' | 'gemini';

/** Priority levels for queued requests */
export enum Priority {
  LOW = 0,
  NORMAL = 1,
  HIGH = 2,
  CRITICAL = 3,
}

/** Extended Redis options with runlimit-specific settings */
export interface RunLimitRedisOptions extends RedisOptions {
  /** Maximum reconnection attempts before giving up. Default: 10 */
  maxReconnectAttempts?: number;
  /** Base delay between reconnection attempts (ms). Default: 1000 */
  reconnectDelayMs?: number;
}

/** Configuration for Redis connection */
export interface RedisConfig {
  /** Redis host */
  host?: string;
  /** Redis port */
  port?: number;
  /** Redis password */
  password?: string;
  /** Redis database number */
  db?: number;
  /** Full Redis URL (alternative to host/port) */
  url?: string;
  /** Key prefix for all runlimit keys */
  keyPrefix?: string;
  /** Existing ioredis instance */
  client?: Redis;
  /** Additional ioredis options */
  options?: RunLimitRedisOptions;
}

/** Throttle state stored in Redis */
export interface ThrottleState {
  /** Whether the endpoint is currently throttled */
  throttled: boolean;
  /** Timestamp when the throttle expires (ms since epoch) */
  retryAfter: number;
  /** Original retry-after value from the API (seconds) */
  retryAfterSeconds: number;
  /** The error message or reason */
  reason: string;
  /** Server/instance that reported the throttle */
  reportedBy: string;
  /** Timestamp when throttle was reported */
  reportedAt: number;
  /** Number of times this endpoint has been throttled */
  throttleCount: number;
}

/** Key identifying a specific endpoint */
export interface ThrottleKey {
  /** The LLM provider */
  provider: Provider;
  /** The model being used (e.g., 'gpt-4', 'gemini-pro') */
  model: string;
  /** The API endpoint/method (e.g., 'chat.completions', 'embeddings') */
  endpoint: string;
}

/** Rate limit information parsed from an error */
export interface RateLimitInfo {
  /** Whether this is a rate limit error */
  isRateLimited: boolean;
  /** Seconds to wait before retrying */
  retryAfterSeconds: number;
  /** The error message */
  message: string;
  /** HTTP status code if available */
  statusCode?: number;
  /** Rate limit headers if available */
  headers?: {
    limit?: number;
    remaining?: number;
    reset?: number;
  };
}

/** Queued request */
export interface QueuedRequest<T = unknown> {
  /** Unique request ID */
  id: string;
  /** The throttle key for this request */
  key: ThrottleKey;
  /** Priority level */
  priority: Priority;
  /** The function to execute */
  execute: () => Promise<T>;
  /** Promise resolve function */
  resolve: (value: T) => void;
  /** Promise reject function */
  reject: (error: Error) => void;
  /** Timestamp when request was queued */
  queuedAt: number;
  /** Number of retry attempts */
  retryCount: number;
  /** Maximum retry attempts */
  maxRetries: number;
}

/** Wrapper options */
export interface WrapperOptions {
  /** The provider type */
  provider: Provider;
  /** Instance identifier for this client */
  instanceId?: string;
  /** Default priority for requests */
  defaultPriority?: Priority;
  /** Maximum retry attempts */
  maxRetries?: number;
  /** Callback when throttled */
  onThrottled?: (info: ThrottleInfo) => void;
  /** Callback when request is queued */
  onQueued?: (info: QueueInfo) => void;
  /** Callback when request is dequeued and executing */
  onDequeued?: (info: QueueInfo) => void;
  /** Model extractor function (to determine model from request args) */
  getModel?: (args: unknown[]) => string;
  /** Endpoint extractor function */
  getEndpoint?: (methodPath: string[]) => string;
}

/** Information about a throttle event */
export interface ThrottleInfo {
  /** The throttle key */
  key: ThrottleKey;
  /** Seconds until retry is allowed */
  retryAfterSeconds: number;
  /** The error that caused throttling */
  error: Error;
  /** Current queue depth for this key */
  queueDepth: number;
}

/** Information about a queued request */
export interface QueueInfo {
  /** Request ID */
  requestId: string;
  /** The throttle key */
  key: ThrottleKey;
  /** Priority level */
  priority: Priority;
  /** Position in queue */
  position: number;
  /** Estimated wait time in ms */
  estimatedWaitMs: number;
}

/** RunLimit configuration */
export interface RunLimitConfig {
  /** Redis configuration */
  redis: RedisConfig;
  /** Instance identifier (defaults to random UUID) */
  instanceId?: string;
  /** Default max retries for queued requests */
  defaultMaxRetries?: number;
  /** How often to check throttle status (ms) */
  pollIntervalMs?: number;
  /** Enable metrics collection */
  enableMetrics?: boolean;
  /** Metrics flush interval (ms) */
  metricsFlushIntervalMs?: number;
  /** Default request timeout in queue (ms). Default: 300000 (5 minutes) */
  requestTimeoutMs?: number;
  /** Maximum time to wait for in-flight requests during shutdown (ms). Default: 30000 */
  shutdownTimeoutMs?: number;
  /** Maximum total queue size across all keys. Default: 10000 */
  maxQueueSize?: number;
  /** Maximum queue size per key. Default: 1000 */
  maxQueueSizePerKey?: number;
  /** Number of consecutive failures before circuit breaker opens. Default: 5 */
  circuitBreakerThreshold?: number;
  /** Time in ms before circuit breaker resets to half-open. Default: 60000 */
  circuitBreakerResetMs?: number;
}

/** Metrics snapshot */
export interface MetricsSnapshot {
  /** Total requests made */
  totalRequests: number;
  /** Successful requests */
  successfulRequests: number;
  /** Failed requests (non-rate-limit errors) */
  failedRequests: number;
  /** Rate limited requests */
  rateLimitedRequests: number;
  /** Currently queued requests */
  queuedRequests: number;
  /** Requests served from queue */
  dequeuedRequests: number;
  /** Total throttle events */
  throttleEvents: number;
  /** Average response time (ms) */
  avgResponseTimeMs: number;
  /** Average queue wait time (ms) */
  avgQueueWaitTimeMs: number;
  /** Metrics by provider/model/endpoint */
  byKey: Map<string, KeyMetrics>;
  /** Timestamp of snapshot */
  timestamp: number;
}

/** Metrics for a specific key */
export interface KeyMetrics {
  key: ThrottleKey;
  requests: number;
  successes: number;
  failures: number;
  rateLimits: number;
  avgResponseTimeMs: number;
  currentQueueDepth: number;
  totalThrottleTimeMs: number;
}

/** Events emitted by RunLimit */
export interface RunLimitEvents {
  /** Emitted when an endpoint becomes throttled */
  throttled: (info: ThrottleInfo) => void;
  /** Emitted when an endpoint throttle is cleared */
  unthrottled: (key: ThrottleKey) => void;
  /** Emitted when a request is queued */
  queued: (info: QueueInfo) => void;
  /** Emitted when a request is dequeued */
  dequeued: (info: QueueInfo) => void;
  /** Emitted on errors */
  error: (error: Error) => void;
  /** Emitted when metrics are flushed */
  metrics: (snapshot: MetricsSnapshot) => void;
}

/** Pub/Sub message types */
export type PubSubMessage =
  | { type: 'throttle'; key: ThrottleKey; state: ThrottleState }
  | { type: 'unthrottle'; key: ThrottleKey }
  | { type: 'ping'; instanceId: string; timestamp: number };
