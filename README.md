# runlimit

[![npm version](https://badge.fury.io/js/runlimit.svg)](https://badge.fury.io/js/runlimit)
[![License: MIT](https://img.shields.io/badge/License-MIT-yellow.svg)](https://opensource.org/licenses/MIT)

**Distributed rate limit handling for LLM APIs using Redis.**

When you have multiple servers/processes calling LLM APIs (OpenAI, Azure OpenAI, Google Gemini), and one hits a rate limit, the others don't know about it. They keep hammering the API, wasting resources and getting more errors.

**runlimit** solves this by coordinating rate limit state across all your instances using Redis pub/sub. When any instance hits a rate limit, all others are instantly notified and pause their requests.

## Features

- 🔄 **Automatic retry with queueing** - Requests are queued when rate limited and automatically retried when the limit clears
- 🌐 **Distributed coordination** - All instances share rate limit state via Redis pub/sub
- 📊 **Granular throttling** - Track limits per provider + model + endpoint
- ⚡ **Priority queue** - High-priority requests get processed first
- 📈 **Built-in metrics** - Track request counts, queue depths, throttle events
- 🔌 **Easy integration** - Wrap existing clients with minimal code changes

## Installation

```bash
npm install runlimit ioredis
```

## Quick Start

```typescript
import { RunLimit, wrapOpenAI, Priority } from 'runlimit';
import OpenAI from 'openai';

// Initialize with Redis
const runlimit = new RunLimit({
  redis: { host: 'localhost', port: 6379 },
  enableMetrics: true,
});

// Connect to Redis
await runlimit.connect();

// Wrap your OpenAI client
const openai = wrapOpenAI(runlimit, new OpenAI({ apiKey: process.env.OPENAI_API_KEY }), {
  onThrottled: (info) => {
    console.log(`Rate limited! Retry after ${info.retryAfterSeconds}s`);
    console.log(`Queue depth: ${info.queueDepth}`);
  },
});

// Use normally - rate limits handled automatically!
const response = await openai.chat.completions.create({
  model: 'gpt-4',
  messages: [{ role: 'user', content: 'Hello!' }],
});

// Graceful shutdown
await runlimit.disconnect();
```

## Supported Providers

### OpenAI

```typescript
import { wrapOpenAI, createOpenAIExecutor, Priority } from 'runlimit';
import OpenAI from 'openai';

// Option 1: Wrap the client (recommended)
const openai = wrapOpenAI(runlimit, new OpenAI({ apiKey: '...' }), {
  defaultPriority: Priority.NORMAL,
  maxRetries: 3,
  onThrottled: (info) => console.log('Throttled:', info),
});

// Use all methods normally
await openai.chat.completions.create({ model: 'gpt-4', messages: [...] });
await openai.embeddings.create({ model: 'text-embedding-ada-002', input: '...' });

// Option 2: Manual execution with executor
const executor = createOpenAIExecutor(runlimit, { defaultModel: 'gpt-4' });

const result = await executor.chat(() =>
  openai.chat.completions.create({ model: 'gpt-4', messages: [...] })
);
```

### Azure OpenAI

```typescript
import { wrapAzure, createAzureExecutor } from 'runlimit';
import { OpenAIClient, AzureKeyCredential } from '@azure/openai';

const client = wrapAzure(
  runlimit,
  new OpenAIClient(
    'https://your-resource.openai.azure.com/',
    new AzureKeyCredential('your-key')
  ),
  {
    onThrottled: (info) => console.log('Throttled:', info),
  }
);

// Use normally
const response = await client.getChatCompletions('your-deployment', [
  { role: 'user', content: 'Hello!' },
]);
```

### Google Gemini

```typescript
import { wrapGemini, wrapGoogleGenerativeAI } from 'runlimit';
import { GoogleGenerativeAI } from '@google/generative-ai';

// Option 1: Wrap at the SDK level
const genAI = wrapGoogleGenerativeAI(
  runlimit,
  new GoogleGenerativeAI('your-api-key'),
  { onThrottled: (info) => console.log('Throttled:', info) }
);

// Models are automatically wrapped
const model = genAI.getGenerativeModel({ model: 'gemini-pro' });
const result = await model.generateContent('Hello!');

// Option 2: Wrap individual models
const genAI2 = new GoogleGenerativeAI('your-api-key');
const wrappedModel = wrapGemini(
  runlimit,
  genAI2.getGenerativeModel({ model: 'gemini-pro' }),
  { modelName: 'gemini-pro' }
);
```

## Configuration

### RunLimit Options

```typescript
const runlimit = new RunLimit({
  // Redis configuration
  redis: {
    host: 'localhost',
    port: 6379,
    password: 'optional-password',
    db: 0,
    keyPrefix: 'runlimit:', // Custom key prefix
    // Or use a URL
    // url: 'redis://user:pass@host:6379/0',
    // Or pass an existing ioredis client
    // client: existingRedisClient,
  },

  // Instance identifier (auto-generated if not provided)
  instanceId: 'server-1',

  // Default max retries for queued requests
  defaultMaxRetries: 3,

  // How often to check if throttle has expired (ms)
  pollIntervalMs: 1000,

  // Enable metrics collection
  enableMetrics: true,

  // How often to emit metrics events (ms)
  metricsFlushIntervalMs: 30000,
});
```

### Wrapper Options

```typescript
const openai = wrapOpenAI(runlimit, client, {
  // Default priority for requests
  defaultPriority: Priority.NORMAL,

  // Max retries before giving up
  maxRetries: 3,

  // Callbacks
  onThrottled: (info) => {
    console.log(`Throttled: ${info.key.provider}/${info.key.model}/${info.key.endpoint}`);
    console.log(`Retry after: ${info.retryAfterSeconds}s`);
    console.log(`Queue depth: ${info.queueDepth}`);
  },
  onQueued: (info) => {
    console.log(`Request ${info.requestId} queued at position ${info.position}`);
  },
  onDequeued: (info) => {
    console.log(`Request ${info.requestId} processing`);
  },

  // Custom model extraction (optional)
  getModel: (args) => args[0]?.model ?? 'unknown',

  // Custom endpoint extraction (optional)
  getEndpoint: (methodPath) => methodPath.join('.'),
});
```

## Priority Queue

Requests can be assigned different priorities. Higher priority requests are processed first when the throttle clears.

```typescript
import { Priority, executeOpenAI } from 'runlimit';

// Priority levels: CRITICAL (3) > HIGH (2) > NORMAL (1) > LOW (0)

// High priority request
await executeOpenAI(runlimit, 'gpt-4', 'chat.completions.create', () =>
  openai.chat.completions.create({ model: 'gpt-4', messages: [...] }),
  { priority: Priority.HIGH }
);

// Low priority batch job
await executeOpenAI(runlimit, 'gpt-4', 'chat.completions.create', () =>
  openai.chat.completions.create({ model: 'gpt-4', messages: [...] }),
  { priority: Priority.LOW }
);
```

## Events

RunLimit emits events you can listen to:

```typescript
runlimit.on('throttled', (info) => {
  console.log(`Throttled: ${info.key.provider}/${info.key.model}`);
  console.log(`Retry after: ${info.retryAfterSeconds}s`);
});

runlimit.on('unthrottled', (key) => {
  console.log(`Throttle cleared: ${key.provider}/${key.model}`);
});

runlimit.on('queued', (info) => {
  console.log(`Request queued: ${info.requestId}`);
});

runlimit.on('dequeued', (info) => {
  console.log(`Request processing: ${info.requestId}`);
});

runlimit.on('metrics', (snapshot) => {
  console.log(`Total requests: ${snapshot.totalRequests}`);
  console.log(`Rate limited: ${snapshot.rateLimitedRequests}`);
  console.log(`Avg response time: ${snapshot.avgResponseTimeMs}ms`);
});

runlimit.on('error', (error) => {
  console.error('RunLimit error:', error);
});
```

## Metrics

Get detailed metrics about your API usage:

```typescript
const metrics = runlimit.getMetrics();

console.log({
  totalRequests: metrics.totalRequests,
  successfulRequests: metrics.successfulRequests,
  failedRequests: metrics.failedRequests,
  rateLimitedRequests: metrics.rateLimitedRequests,
  queuedRequests: metrics.queuedRequests,
  avgResponseTimeMs: metrics.avgResponseTimeMs,
  avgQueueWaitTimeMs: metrics.avgQueueWaitTimeMs,
});

// Per-key metrics
for (const [keyStr, keyMetrics] of metrics.byKey) {
  console.log(`${keyStr}: ${keyMetrics.requests} requests, ${keyMetrics.rateLimits} rate limits`);
}

// Reset metrics
runlimit.resetMetrics();
```

## Manual Rate Limit Management

```typescript
// Check if a specific endpoint is throttled
const isThrottled = await runlimit.isThrottled({
  provider: 'openai',
  model: 'gpt-4',
  endpoint: 'chat.completions.create',
});

// Get time until retry is allowed
const waitMs = await runlimit.getTimeUntilRetry({
  provider: 'openai',
  model: 'gpt-4',
  endpoint: 'chat.completions.create',
});

// Get all currently throttled keys
const throttledKeys = await runlimit.getThrottledKeys();

// Manually clear a throttle
await runlimit.clearThrottle({
  provider: 'openai',
  model: 'gpt-4',
  endpoint: 'chat.completions.create',
});

// Get queue statistics
const queueStats = runlimit.getQueueStats();
console.log(`Total queued: ${queueStats.totalQueued}`);
```

## Architecture

```
┌─────────────┐     ┌─────────────┐     ┌─────────────┐
│  Server 1   │     │  Server 2   │     │  Server 3   │
│  runlimit   │     │  runlimit   │     │  runlimit   │
│   wrapper   │     │   wrapper   │     │   wrapper   │
└──────┬──────┘     └──────┬──────┘     └──────┬──────┘
       │                   │                   │
       └───────────────────┼───────────────────┘
                           │
                    ┌──────▼──────┐
                    │    Redis    │
                    │ (pub/sub +  │
                    │  state)     │
                    └─────────────┘
```

When Server 1 hits a rate limit:
1. It stores the throttle state in Redis with TTL
2. It publishes a message to the pub/sub channel
3. Servers 2 and 3 receive the message instantly
4. All servers queue new requests for that endpoint
5. When TTL expires, any server can process the queue
6. An "unthrottle" message is published to notify others

## API Reference

### RunLimit

| Method | Description |
|--------|-------------|
| `connect()` | Connect to Redis |
| `disconnect()` | Disconnect and clean up |
| `wrap(client, options)` | Wrap an LLM client |
| `execute(key, fn, options)` | Execute with rate limit handling |
| `isThrottled(key)` | Check if endpoint is throttled |
| `getTimeUntilRetry(key)` | Get ms until retry allowed |
| `getThrottledKeys()` | Get all throttled keys |
| `clearThrottle(key)` | Manually clear throttle |
| `getMetrics()` | Get metrics snapshot |
| `resetMetrics()` | Reset metrics |
| `getQueueStats()` | Get queue statistics |

### Provider Helpers

| Function | Description |
|----------|-------------|
| `wrapOpenAI(runlimit, client, options)` | Wrap OpenAI client |
| `wrapAzure(runlimit, client, options)` | Wrap Azure OpenAI client |
| `wrapGemini(runlimit, client, options)` | Wrap Gemini model |
| `wrapGoogleGenerativeAI(runlimit, client, options)` | Wrap Gemini SDK |
| `executeOpenAI(runlimit, model, endpoint, fn, options)` | Manual OpenAI execution |
| `executeAzure(runlimit, deployment, endpoint, fn, options)` | Manual Azure execution |
| `executeGemini(runlimit, model, endpoint, fn, options)` | Manual Gemini execution |

## License

MIT © Adam Lynn
