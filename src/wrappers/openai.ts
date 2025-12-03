/**
 * OpenAI-specific wrapper utilities
 */

import type { RunLimit } from '../RunLimit.js';
import type { WrapperOptions, ThrottleKey, Priority } from '../types.js';
import { Priority as PriorityEnum } from '../types.js';

/**
 * Known OpenAI endpoints that can be rate limited
 */
export const OPENAI_ENDPOINTS = {
  CHAT_COMPLETIONS: 'chat.completions.create',
  COMPLETIONS: 'completions.create',
  EMBEDDINGS: 'embeddings.create',
  IMAGES_GENERATE: 'images.generate',
  IMAGES_EDIT: 'images.edit',
  IMAGES_VARIATIONS: 'images.createVariation',
  AUDIO_TRANSCRIPTIONS: 'audio.transcriptions.create',
  AUDIO_TRANSLATIONS: 'audio.translations.create',
  AUDIO_SPEECH: 'audio.speech.create',
  MODERATIONS: 'moderations.create',
  FILES_CREATE: 'files.create',
  FINE_TUNING_CREATE: 'fineTuning.jobs.create',
  ASSISTANTS_CREATE: 'beta.assistants.create',
  THREADS_CREATE: 'beta.threads.create',
  THREADS_RUNS_CREATE: 'beta.threads.runs.create',
} as const;

/**
 * Default model extractor for OpenAI
 */
function getOpenAIModel(args: unknown[]): string {
  if (args.length === 0) return 'unknown';

  const options = args[0] as Record<string, unknown> | undefined;
  if (!options || typeof options !== 'object') return 'unknown';

  return (options.model as string) || 'unknown';
}

/**
 * Default endpoint extractor for OpenAI
 */
function getOpenAIEndpoint(methodPath: string[]): string {
  return methodPath.join('.');
}

/**
 * Options specific to OpenAI wrapper
 */
export interface OpenAIWrapperOptions extends Omit<WrapperOptions, 'provider'> {
  /** Override default model extraction */
  getModel?: (args: unknown[]) => string;
  /** Override default endpoint extraction */
  getEndpoint?: (methodPath: string[]) => string;
}

/**
 * Wrap an OpenAI client with rate limit handling
 * 
 * @example
 * ```typescript
 * import OpenAI from 'openai';
 * import { RunLimit, wrapOpenAI } from 'runlimit';
 * 
 * const runlimit = new RunLimit({ redis: { host: 'localhost' } });
 * await runlimit.connect();
 * 
 * const openai = wrapOpenAI(runlimit, new OpenAI({ apiKey: '...' }), {
 *   onThrottled: (info) => console.log('Rate limited:', info),
 * });
 * 
 * // Use normally - rate limits handled automatically!
 * const response = await openai.chat.completions.create({
 *   model: 'gpt-4',
 *   messages: [{ role: 'user', content: 'Hello!' }]
 * });
 * ```
 */
export function wrapOpenAI<T extends object>(
  runlimit: RunLimit,
  client: T,
  options: OpenAIWrapperOptions = {}
): T {
  return runlimit.wrap(client, {
    ...options,
    provider: 'openai',
    getModel: options.getModel ?? getOpenAIModel,
    getEndpoint: options.getEndpoint ?? getOpenAIEndpoint,
  });
}

/**
 * Create a throttle key for OpenAI requests
 */
export function createOpenAIKey(
  model: string,
  endpoint: string
): ThrottleKey {
  return {
    provider: 'openai',
    model,
    endpoint,
  };
}

/**
 * Helper to manually execute an OpenAI request with rate limit handling
 * 
 * @example
 * ```typescript
 * const result = await executeOpenAI(
 *   runlimit,
 *   'gpt-4',
 *   'chat.completions.create',
 *   () => openai.chat.completions.create({ model: 'gpt-4', messages: [...] })
 * );
 * ```
 */
export async function executeOpenAI<T>(
  runlimit: RunLimit,
  model: string,
  endpoint: string,
  fn: () => Promise<T>,
  options: { priority?: Priority; maxRetries?: number } = {}
): Promise<T> {
  const key = createOpenAIKey(model, endpoint);
  return runlimit.execute(key, fn, {
    ...options,
    provider: 'openai',
  });
}

/**
 * Batch execute multiple OpenAI requests with rate limit handling
 * Requests are processed sequentially to respect rate limits
 */
export async function batchExecuteOpenAI<T>(
  runlimit: RunLimit,
  model: string,
  endpoint: string,
  requests: Array<() => Promise<T>>,
  options: { priority?: Priority; maxRetries?: number } = {}
): Promise<T[]> {
  const results: T[] = [];

  for (const fn of requests) {
    const result = await executeOpenAI(runlimit, model, endpoint, fn, options);
    results.push(result);
  }

  return results;
}

/**
 * Create a pre-configured OpenAI executor
 * 
 * @example
 * ```typescript
 * const executor = createOpenAIExecutor(runlimit, {
 *   defaultModel: 'gpt-4',
 *   defaultPriority: Priority.HIGH,
 * });
 * 
 * const result = await executor.chat(
 *   () => openai.chat.completions.create({ model: 'gpt-4', messages: [...] })
 * );
 * ```
 */
export function createOpenAIExecutor(
  runlimit: RunLimit,
  config: {
    defaultModel?: string;
    defaultPriority?: Priority;
    maxRetries?: number;
  } = {}
) {
  const {
    defaultModel = 'gpt-4',
    defaultPriority = PriorityEnum.NORMAL,
    maxRetries,
  } = config;

  return {
    chat: <T>(fn: () => Promise<T>, model?: string) =>
      executeOpenAI(runlimit, model ?? defaultModel, OPENAI_ENDPOINTS.CHAT_COMPLETIONS, fn, {
        priority: defaultPriority,
        maxRetries,
      }),

    completions: <T>(fn: () => Promise<T>, model?: string) =>
      executeOpenAI(runlimit, model ?? defaultModel, OPENAI_ENDPOINTS.COMPLETIONS, fn, {
        priority: defaultPriority,
        maxRetries,
      }),

    embeddings: <T>(fn: () => Promise<T>, model?: string) =>
      executeOpenAI(runlimit, model ?? 'text-embedding-ada-002', OPENAI_ENDPOINTS.EMBEDDINGS, fn, {
        priority: defaultPriority,
        maxRetries,
      }),

    images: <T>(fn: () => Promise<T>) =>
      executeOpenAI(runlimit, 'dall-e-3', OPENAI_ENDPOINTS.IMAGES_GENERATE, fn, {
        priority: defaultPriority,
        maxRetries,
      }),

    audio: {
      transcribe: <T>(fn: () => Promise<T>) =>
        executeOpenAI(runlimit, 'whisper-1', OPENAI_ENDPOINTS.AUDIO_TRANSCRIPTIONS, fn, {
          priority: defaultPriority,
          maxRetries,
        }),
      translate: <T>(fn: () => Promise<T>) =>
        executeOpenAI(runlimit, 'whisper-1', OPENAI_ENDPOINTS.AUDIO_TRANSLATIONS, fn, {
          priority: defaultPriority,
          maxRetries,
        }),
      speech: <T>(fn: () => Promise<T>) =>
        executeOpenAI(runlimit, 'tts-1', OPENAI_ENDPOINTS.AUDIO_SPEECH, fn, {
          priority: defaultPriority,
          maxRetries,
        }),
    },

    moderation: <T>(fn: () => Promise<T>) =>
      executeOpenAI(runlimit, 'text-moderation-latest', OPENAI_ENDPOINTS.MODERATIONS, fn, {
        priority: defaultPriority,
        maxRetries,
      }),
  };
}
