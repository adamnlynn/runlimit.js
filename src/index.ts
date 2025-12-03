/**
 * runlimit - Distributed rate limit handling for LLM APIs
 * 
 * @packageDocumentation
 */

// Core exports
export { RunLimit, Priority, QueueFullError, QueueTimeoutError } from './RunLimit.js';
export type { RunLimitHealthStatus } from './RunLimit.js';
export { RedisStore, throttleKeyToString, stringToThrottleKey } from './RedisStore.js';
export { PriorityQueue } from './PriorityQueue.js';
export { MetricsCollector } from './MetricsCollector.js';

// Provider wrappers
export {
  // OpenAI
  wrapOpenAI,
  createOpenAIKey,
  executeOpenAI,
  batchExecuteOpenAI,
  createOpenAIExecutor,
  OPENAI_ENDPOINTS,
  type OpenAIWrapperOptions,
  // Azure
  wrapAzure,
  createAzureKey,
  executeAzure,
  batchExecuteAzure,
  createAzureExecutor,
  AZURE_ENDPOINTS,
  type AzureWrapperOptions,
  // Gemini
  wrapGemini,
  wrapGoogleGenerativeAI,
  createGeminiKey,
  executeGemini,
  batchExecuteGemini,
  createGeminiExecutor,
  GEMINI_ENDPOINTS,
  type GeminiWrapperOptions,
} from './wrappers/index.js';

// Utilities
export {
  parseRateLimitError,
  isRateLimitError,
  getRetryAfterSeconds,
} from './utils/index.js';

// Types
export type {
  Provider,
  RedisConfig,
  ThrottleState,
  ThrottleKey,
  RateLimitInfo,
  QueuedRequest,
  WrapperOptions,
  ThrottleInfo,
  QueueInfo,
  RunLimitConfig,
  MetricsSnapshot,
  KeyMetrics,
  RunLimitEvents,
  PubSubMessage,
} from './types.js';
