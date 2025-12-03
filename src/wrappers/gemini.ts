/**
 * Google Gemini-specific wrapper utilities
 */

import type { RunLimit } from '../RunLimit.js';
import type { WrapperOptions, ThrottleKey, Priority } from '../types.js';
import { Priority as PriorityEnum } from '../types.js';

/**
 * Known Gemini endpoints that can be rate limited
 */
export const GEMINI_ENDPOINTS = {
  GENERATE_CONTENT: 'generateContent',
  GENERATE_CONTENT_STREAM: 'generateContentStream',
  COUNT_TOKENS: 'countTokens',
  EMBED_CONTENT: 'embedContent',
  BATCH_EMBED_CONTENTS: 'batchEmbedContents',
  START_CHAT: 'startChat',
  SEND_MESSAGE: 'sendMessage',
  SEND_MESSAGE_STREAM: 'sendMessageStream',
} as const;

/**
 * Default model extractor for Gemini
 * Gemini typically has the model set at client creation time
 */
function getGeminiModel(args: unknown[]): string {
  if (args.length === 0) return 'default';

  const options = args[0] as Record<string, unknown> | undefined;
  if (!options || typeof options !== 'object') return 'default';

  // Check for model in various places
  return (
    (options.model as string) ||
    (options.modelName as string) ||
    'default'
  );
}

/**
 * Default endpoint extractor for Gemini
 */
function getGeminiEndpoint(methodPath: string[]): string {
  return methodPath.join('.');
}

/**
 * Options specific to Gemini wrapper
 */
export interface GeminiWrapperOptions extends Omit<WrapperOptions, 'provider'> {
  /** The model name (if known at wrap time) */
  modelName?: string;
  /** Override default model extraction */
  getModel?: (args: unknown[]) => string;
  /** Override default endpoint extraction */
  getEndpoint?: (methodPath: string[]) => string;
}

/**
 * Wrap a Gemini GenerativeModel client with rate limit handling
 * 
 * @example
 * ```typescript
 * import { GoogleGenerativeAI } from '@google/generative-ai';
 * import { RunLimit, wrapGemini } from 'runlimit';
 * 
 * const runlimit = new RunLimit({ redis: { host: 'localhost' } });
 * await runlimit.connect();
 * 
 * const genAI = new GoogleGenerativeAI('your-api-key');
 * const model = wrapGemini(
 *   runlimit,
 *   genAI.getGenerativeModel({ model: 'gemini-pro' }),
 *   {
 *     modelName: 'gemini-pro',
 *     onThrottled: (info) => console.log('Rate limited:', info),
 *   }
 * );
 * 
 * // Use normally - rate limits handled automatically!
 * const result = await model.generateContent('Hello!');
 * ```
 */
export function wrapGemini<T extends object>(
  runlimit: RunLimit,
  client: T,
  options: GeminiWrapperOptions = {}
): T {
  const { modelName, ...restOptions } = options;

  // Create a custom model extractor that uses the provided modelName
  const getModel = options.getModel ?? ((args: unknown[]) => {
    if (modelName) return modelName;
    return getGeminiModel(args);
  });

  return runlimit.wrap(client, {
    ...restOptions,
    provider: 'gemini',
    getModel,
    getEndpoint: options.getEndpoint ?? getGeminiEndpoint,
  });
}

/**
 * Wrap the main GoogleGenerativeAI client
 * This wraps the getGenerativeModel method to return wrapped models
 * 
 * @example
 * ```typescript
 * const genAI = wrapGoogleGenerativeAI(
 *   runlimit,
 *   new GoogleGenerativeAI('your-api-key'),
 *   { onThrottled: (info) => console.log('Rate limited:', info) }
 * );
 * 
 * // Models returned are automatically wrapped
 * const model = genAI.getGenerativeModel({ model: 'gemini-pro' });
 * const result = await model.generateContent('Hello!');
 * ```
 */
export function wrapGoogleGenerativeAI<T extends object>(
  runlimit: RunLimit,
  client: T,
  options: Omit<GeminiWrapperOptions, 'modelName'> = {}
): T {
  // We need to intercept getGenerativeModel to wrap the returned model
  return new Proxy(client, {
    get(target, prop) {
      const value = (target as Record<string | symbol, unknown>)[prop];

      if (prop === 'getGenerativeModel' && typeof value === 'function') {
        return function (modelParams: { model: string; [key: string]: unknown }) {
          const model = (value as Function).call(target, modelParams);
          return wrapGemini(runlimit, model, {
            ...options,
            modelName: modelParams.model,
          });
        };
      }

      return value;
    },
  }) as T;
}

/**
 * Create a throttle key for Gemini requests
 */
export function createGeminiKey(
  model: string,
  endpoint: string
): ThrottleKey {
  return {
    provider: 'gemini',
    model,
    endpoint,
  };
}

/**
 * Helper to manually execute a Gemini request with rate limit handling
 * 
 * @example
 * ```typescript
 * const result = await executeGemini(
 *   runlimit,
 *   'gemini-pro',
 *   'generateContent',
 *   () => model.generateContent('Hello!')
 * );
 * ```
 */
export async function executeGemini<T>(
  runlimit: RunLimit,
  model: string,
  endpoint: string,
  fn: () => Promise<T>,
  options: { priority?: Priority; maxRetries?: number } = {}
): Promise<T> {
  const key = createGeminiKey(model, endpoint);
  return runlimit.execute(key, fn, {
    ...options,
    provider: 'gemini',
  });
}

/**
 * Batch execute multiple Gemini requests with rate limit handling
 * Requests are processed sequentially to respect rate limits
 */
export async function batchExecuteGemini<T>(
  runlimit: RunLimit,
  model: string,
  endpoint: string,
  requests: Array<() => Promise<T>>,
  options: { priority?: Priority; maxRetries?: number } = {}
): Promise<T[]> {
  const results: T[] = [];

  for (const fn of requests) {
    const result = await executeGemini(runlimit, model, endpoint, fn, options);
    results.push(result);
  }

  return results;
}

/**
 * Create a pre-configured Gemini executor
 * 
 * @example
 * ```typescript
 * const executor = createGeminiExecutor(runlimit, {
 *   defaultModel: 'gemini-pro',
 *   defaultPriority: Priority.HIGH,
 * });
 * 
 * const result = await executor.generate(
 *   () => model.generateContent('Hello!')
 * );
 * ```
 */
export function createGeminiExecutor(
  runlimit: RunLimit,
  config: {
    defaultModel?: string;
    defaultPriority?: Priority;
    maxRetries?: number;
  } = {}
) {
  const {
    defaultModel = 'gemini-pro',
    defaultPriority = PriorityEnum.NORMAL,
    maxRetries,
  } = config;

  return {
    generate: <T>(fn: () => Promise<T>, model?: string) =>
      executeGemini(runlimit, model ?? defaultModel, GEMINI_ENDPOINTS.GENERATE_CONTENT, fn, {
        priority: defaultPriority,
        maxRetries,
      }),

    generateStream: <T>(fn: () => Promise<T>, model?: string) =>
      executeGemini(runlimit, model ?? defaultModel, GEMINI_ENDPOINTS.GENERATE_CONTENT_STREAM, fn, {
        priority: defaultPriority,
        maxRetries,
      }),

    countTokens: <T>(fn: () => Promise<T>, model?: string) =>
      executeGemini(runlimit, model ?? defaultModel, GEMINI_ENDPOINTS.COUNT_TOKENS, fn, {
        priority: defaultPriority,
        maxRetries,
      }),

    embed: <T>(fn: () => Promise<T>, model?: string) =>
      executeGemini(runlimit, model ?? 'embedding-001', GEMINI_ENDPOINTS.EMBED_CONTENT, fn, {
        priority: defaultPriority,
        maxRetries,
      }),

    batchEmbed: <T>(fn: () => Promise<T>, model?: string) =>
      executeGemini(runlimit, model ?? 'embedding-001', GEMINI_ENDPOINTS.BATCH_EMBED_CONTENTS, fn, {
        priority: defaultPriority,
        maxRetries,
      }),

    chat: {
      sendMessage: <T>(fn: () => Promise<T>, model?: string) =>
        executeGemini(runlimit, model ?? defaultModel, GEMINI_ENDPOINTS.SEND_MESSAGE, fn, {
          priority: defaultPriority,
          maxRetries,
        }),
      sendMessageStream: <T>(fn: () => Promise<T>, model?: string) =>
        executeGemini(runlimit, model ?? defaultModel, GEMINI_ENDPOINTS.SEND_MESSAGE_STREAM, fn, {
          priority: defaultPriority,
          maxRetries,
        }),
    },
  };
}
