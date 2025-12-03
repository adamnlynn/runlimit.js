/**
 * Example: Using runlimit with OpenAI
 *
 * This example demonstrates how to wrap an OpenAI client with runlimit
 * to automatically handle rate limits across distributed servers.
 */

import { RunLimit, wrapOpenAI, Priority } from 'runlimit';
import OpenAI from 'openai';

async function main() {
  // Initialize RunLimit with Redis connection
  const runlimit = new RunLimit({
    redis: {
      host: process.env.REDIS_HOST || 'localhost',
      port: parseInt(process.env.REDIS_PORT || '6379', 10),
      password: process.env.REDIS_PASSWORD,
    },
    instanceId: `example-server-${process.pid}`,
    enableMetrics: true,
    metricsFlushIntervalMs: 10000, // Log metrics every 10 seconds
  });

  // Set up event listeners
  runlimit.on('throttled', (info) => {
    console.log('🚫 Rate limited!');
    console.log(`   Provider: ${info.key.provider}`);
    console.log(`   Model: ${info.key.model}`);
    console.log(`   Endpoint: ${info.key.endpoint}`);
    console.log(`   Retry after: ${info.retryAfterSeconds}s`);
    console.log(`   Queue depth: ${info.queueDepth}`);
  });

  runlimit.on('unthrottled', (key) => {
    console.log('✅ Throttle cleared!');
    console.log(`   ${key.provider}/${key.model}/${key.endpoint}`);
  });

  runlimit.on('queued', (info) => {
    console.log(`📥 Request queued: ${info.requestId} (position: ${info.position})`);
  });

  runlimit.on('dequeued', (info) => {
    console.log(`📤 Request dequeued: ${info.requestId}`);
  });

  runlimit.on('metrics', (snapshot) => {
    console.log('\n📊 Metrics:');
    console.log(`   Total requests: ${snapshot.totalRequests}`);
    console.log(`   Successful: ${snapshot.successfulRequests}`);
    console.log(`   Rate limited: ${snapshot.rateLimitedRequests}`);
    console.log(`   Avg response time: ${snapshot.avgResponseTimeMs.toFixed(2)}ms`);
    console.log(`   Avg queue wait: ${snapshot.avgQueueWaitTimeMs.toFixed(2)}ms\n`);
  });

  // Connect to Redis
  console.log('Connecting to Redis...');
  await runlimit.connect();
  console.log('Connected!\n');

  // Wrap the OpenAI client
  const openai = wrapOpenAI(
    runlimit,
    new OpenAI({ apiKey: process.env.OPENAI_API_KEY }),
    {
      defaultPriority: Priority.NORMAL,
      maxRetries: 3,
    }
  );

  // Example 1: Simple chat completion
  console.log('Example 1: Simple chat completion');
  console.log('─'.repeat(40));

  try {
    const response = await openai.chat.completions.create({
      model: 'gpt-3.5-turbo',
      messages: [{ role: 'user', content: 'Say "Hello, runlimit!"' }],
      max_tokens: 50,
    });

    console.log('Response:', response.choices[0]?.message?.content);
  } catch (error) {
    console.error('Error:', error);
  }

  // Example 2: Multiple concurrent requests
  console.log('\nExample 2: Multiple concurrent requests');
  console.log('─'.repeat(40));

  const prompts = [
    'What is 2+2?',
    'What color is the sky?',
    'Name a planet.',
    'What is the capital of France?',
    'How many days in a week?',
  ];

  try {
    const responses = await Promise.all(
      prompts.map((prompt) =>
        openai.chat.completions.create({
          model: 'gpt-3.5-turbo',
          messages: [{ role: 'user', content: prompt }],
          max_tokens: 20,
        })
      )
    );

    responses.forEach((response, i) => {
      console.log(`Q: ${prompts[i]}`);
      console.log(`A: ${response.choices[0]?.message?.content}\n`);
    });
  } catch (error) {
    console.error('Error:', error);
  }

  // Example 3: Embeddings
  console.log('\nExample 3: Embeddings');
  console.log('─'.repeat(40));

  try {
    const embedding = await openai.embeddings.create({
      model: 'text-embedding-ada-002',
      input: 'The quick brown fox jumps over the lazy dog.',
    });

    console.log(`Embedding dimensions: ${embedding.data[0]?.embedding.length}`);
  } catch (error) {
    console.error('Error:', error);
  }

  // Print final metrics
  console.log('\n' + '═'.repeat(40));
  const metrics = runlimit.getMetrics();
  console.log('Final Metrics:');
  console.log(`  Total requests: ${metrics.totalRequests}`);
  console.log(`  Successful: ${metrics.successfulRequests}`);
  console.log(`  Failed: ${metrics.failedRequests}`);
  console.log(`  Rate limited: ${metrics.rateLimitedRequests}`);
  console.log(`  Throttle events: ${metrics.throttleEvents}`);

  // Graceful shutdown
  console.log('\nDisconnecting...');
  await runlimit.disconnect();
  console.log('Done!');
}

main().catch(console.error);
