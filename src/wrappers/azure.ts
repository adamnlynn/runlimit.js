/**
 * Azure OpenAI-specific wrapper utilities
 */

import type { RunLimit } from '../RunLimit.js';
import type { WrapperOptions, ThrottleKey, Priority } from '../types.js';
import { Priority as PriorityEnum } from '../types.js';

/**
 * Known Azure OpenAI endpoints that can be rate limited
 */
export const AZURE_ENDPOINTS = {
  CHAT_COMPLETIONS: 'getChatCompletions',
  COMPLETIONS: 'getCompletions',
  EMBEDDINGS: 'getEmbeddings',
  IMAGES_GENERATE: 'getImages',
  AUDIO_TRANSCRIPTIONS: 'getAudioTranscription',
  AUDIO_TRANSLATIONS: 'getAudioTranslation',
} as const;

/**
 * Default model extractor for Azure OpenAI
 * Azure uses deployment names instead of model names
 */
function getAzureModel(args: unknown[]): string {
  // Azure OpenAI SDK typically passes deployment name as first arg
  if (args.length === 0) return 'unknown';

  // First argument is usually the deployment name (string)
  if (typeof args[0] === 'string') {
    return args[0];
  }

  // Or it might be in options object
  const options = args[0] as Record<string, unknown> | undefined;
  if (options && typeof options === 'object') {
    return (
      (options.deploymentName as string) ||
      (options.deployment as string) ||
      (options.model as string) ||
      'unknown'
    );
  }

  return 'unknown';
}

/**
 * Default endpoint extractor for Azure OpenAI
 */
function getAzureEndpoint(methodPath: string[]): string {
  return methodPath.join('.');
}

/**
 * Options specific to Azure OpenAI wrapper
 */
export interface AzureWrapperOptions extends Omit<WrapperOptions, 'provider'> {
  /** The Azure resource endpoint URL */
  endpoint?: string;
  /** Override default model extraction */
  getModel?: (args: unknown[]) => string;
  /** Override default endpoint extraction */
  getEndpoint?: (methodPath: string[]) => string;
}

/**
 * Wrap an Azure OpenAI client with rate limit handling
 * 
 * @example
 * ```typescript
 * import { OpenAIClient, AzureKeyCredential } from '@azure/openai';
 * import { RunLimit, wrapAzure } from 'runlimit';
 * 
 * const runlimit = new RunLimit({ redis: { host: 'localhost' } });
 * await runlimit.connect();
 * 
 * const client = wrapAzure(
 *   runlimit,
 *   new OpenAIClient(
 *     'https://your-resource.openai.azure.com/',
 *     new AzureKeyCredential('your-key')
 *   ),
 *   {
 *     onThrottled: (info) => console.log('Rate limited:', info),
 *   }
 * );
 * 
 * // Use normally - rate limits handled automatically!
 * const response = await client.getChatCompletions(
 *   'your-deployment',
 *   [{ role: 'user', content: 'Hello!' }]
 * );
 * ```
 */
export function wrapAzure<T extends object>(
  runlimit: RunLimit,
  client: T,
  options: AzureWrapperOptions = {}
): T {
  return runlimit.wrap(client, {
    ...options,
    provider: 'azure',
    getModel: options.getModel ?? getAzureModel,
    getEndpoint: options.getEndpoint ?? getAzureEndpoint,
  });
}

/**
 * Create a throttle key for Azure OpenAI requests
 */
export function createAzureKey(
  deploymentName: string,
  endpoint: string
): ThrottleKey {
  return {
    provider: 'azure',
    model: deploymentName,
    endpoint,
  };
}

/**
 * Helper to manually execute an Azure OpenAI request with rate limit handling
 * 
 * @example
 * ```typescript
 * const result = await executeAzure(
 *   runlimit,
 *   'my-gpt4-deployment',
 *   'getChatCompletions',
 *   () => client.getChatCompletions('my-gpt4-deployment', messages)
 * );
 * ```
 */
export async function executeAzure<T>(
  runlimit: RunLimit,
  deploymentName: string,
  endpoint: string,
  fn: () => Promise<T>,
  options: { priority?: Priority; maxRetries?: number } = {}
): Promise<T> {
  const key = createAzureKey(deploymentName, endpoint);
  return runlimit.execute(key, fn, {
    ...options,
    provider: 'azure',
  });
}

/**
 * Batch execute multiple Azure OpenAI requests with rate limit handling
 * Requests are processed sequentially to respect rate limits
 */
export async function batchExecuteAzure<T>(
  runlimit: RunLimit,
  deploymentName: string,
  endpoint: string,
  requests: Array<() => Promise<T>>,
  options: { priority?: Priority; maxRetries?: number } = {}
): Promise<T[]> {
  const results: T[] = [];

  for (const fn of requests) {
    const result = await executeAzure(runlimit, deploymentName, endpoint, fn, options);
    results.push(result);
  }

  return results;
}

/**
 * Create a pre-configured Azure OpenAI executor
 * 
 * @example
 * ```typescript
 * const executor = createAzureExecutor(runlimit, {
 *   defaultDeployment: 'my-gpt4-deployment',
 *   defaultPriority: Priority.HIGH,
 * });
 * 
 * const result = await executor.chat(
 *   () => client.getChatCompletions('my-gpt4-deployment', messages)
 * );
 * ```
 */
export function createAzureExecutor(
  runlimit: RunLimit,
  config: {
    defaultDeployment?: string;
    defaultPriority?: Priority;
    maxRetries?: number;
  } = {}
) {
  const {
    defaultDeployment = 'default',
    defaultPriority = PriorityEnum.NORMAL,
    maxRetries,
  } = config;

  return {
    chat: <T>(fn: () => Promise<T>, deployment?: string) =>
      executeAzure(runlimit, deployment ?? defaultDeployment, AZURE_ENDPOINTS.CHAT_COMPLETIONS, fn, {
        priority: defaultPriority,
        maxRetries,
      }),

    completions: <T>(fn: () => Promise<T>, deployment?: string) =>
      executeAzure(runlimit, deployment ?? defaultDeployment, AZURE_ENDPOINTS.COMPLETIONS, fn, {
        priority: defaultPriority,
        maxRetries,
      }),

    embeddings: <T>(fn: () => Promise<T>, deployment?: string) =>
      executeAzure(runlimit, deployment ?? defaultDeployment, AZURE_ENDPOINTS.EMBEDDINGS, fn, {
        priority: defaultPriority,
        maxRetries,
      }),

    images: <T>(fn: () => Promise<T>, deployment?: string) =>
      executeAzure(runlimit, deployment ?? defaultDeployment, AZURE_ENDPOINTS.IMAGES_GENERATE, fn, {
        priority: defaultPriority,
        maxRetries,
      }),

    audio: {
      transcribe: <T>(fn: () => Promise<T>, deployment?: string) =>
        executeAzure(runlimit, deployment ?? defaultDeployment, AZURE_ENDPOINTS.AUDIO_TRANSCRIPTIONS, fn, {
          priority: defaultPriority,
          maxRetries,
        }),
      translate: <T>(fn: () => Promise<T>, deployment?: string) =>
        executeAzure(runlimit, deployment ?? defaultDeployment, AZURE_ENDPOINTS.AUDIO_TRANSLATIONS, fn, {
          priority: defaultPriority,
          maxRetries,
        }),
    },
  };
}
