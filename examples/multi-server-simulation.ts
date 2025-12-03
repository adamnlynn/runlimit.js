/**
 * Example: Multi-server simulation
 *
 * This example simulates multiple servers sharing rate limit state.
 * Run multiple instances of this script to see the coordination in action.
 */

import { RunLimit, executeOpenAI, Priority } from 'runlimit';
import OpenAI from 'openai';

const SERVER_ID = process.env.SERVER_ID || `server-${Math.random().toString(36).substring(2, 8)}`;

async function main() {
  console.log(`\n🖥️  Starting ${SERVER_ID}`);
  console.log('═'.repeat(50));

  // Initialize RunLimit
  const runlimit = new RunLimit({
    redis: {
      host: process.env.REDIS_HOST || 'localhost',
      port: parseInt(process.env.REDIS_PORT || '6379', 10),
    },
    instanceId: SERVER_ID,
    enableMetrics: true,
    pollIntervalMs: 500, // Check throttle status frequently
  });

  // Track events
  runlimit.on('throttled', (info) => {
    console.log(`\n🚫 [${SERVER_ID}] THROTTLED!`);
    console.log(`   From: ${info.error.message}`);
    console.log(`   Retry after: ${info.retryAfterSeconds}s`);
    console.log(`   Queued: ${info.queueDepth} requests`);
  });

  runlimit.on('unthrottled', (key) => {
    console.log(`\n✅ [${SERVER_ID}] Throttle cleared for ${key.model}`);
  });

  runlimit.on('queued', (info) => {
    console.log(`📥 [${SERVER_ID}] Queued request ${info.requestId.substring(0, 8)}... (position: ${info.position + 1})`);
  });

  runlimit.on('dequeued', (info) => {
    console.log(`📤 [${SERVER_ID}] Processing queued request ${info.requestId.substring(0, 8)}...`);
  });

  // Connect to Redis
  console.log(`Connecting to Redis...`);
  await runlimit.connect();
  console.log(`Connected! Listening for rate limit events from other servers.\n`);

  // Create OpenAI client (not wrapped - we'll use manual execution for control)
  const openai = new OpenAI({ apiKey: process.env.OPENAI_API_KEY });

  // Simulate making requests
  const makeRequest = async (requestNum: number) => {
    const startTime = Date.now();
    console.log(`\n📤 [${SERVER_ID}] Request #${requestNum} starting...`);

    try {
      const result = await executeOpenAI(
        runlimit,
        'gpt-3.5-turbo',
        'chat.completions.create',
        () =>
          openai.chat.completions.create({
            model: 'gpt-3.5-turbo',
            messages: [{ role: 'user', content: `Say "Request ${requestNum} from ${SERVER_ID}"` }],
            max_tokens: 30,
          }),
        { priority: Priority.NORMAL }
      );

      const elapsed = Date.now() - startTime;
      console.log(`✅ [${SERVER_ID}] Request #${requestNum} completed in ${elapsed}ms`);
      console.log(`   Response: ${result.choices[0]?.message?.content}`);
    } catch (error) {
      const elapsed = Date.now() - startTime;
      console.log(`❌ [${SERVER_ID}] Request #${requestNum} failed after ${elapsed}ms`);
      console.log(`   Error: ${error instanceof Error ? error.message : error}`);
    }
  };

  // Make several requests with delays to simulate real usage
  console.log('Starting request simulation...');
  console.log('Press Ctrl+C to stop.\n');

  let requestCount = 0;
  
  // Make requests every 2 seconds
  const interval = setInterval(async () => {
    requestCount++;
    await makeRequest(requestCount);

    // Print queue stats periodically
    if (requestCount % 5 === 0) {
      const stats = runlimit.getQueueStats();
      const throttled = await runlimit.getThrottledKeys();
      console.log(`\n📊 [${SERVER_ID}] Stats after ${requestCount} requests:`);
      console.log(`   Queued: ${stats.totalQueued}`);
      console.log(`   Throttled endpoints: ${throttled.length}`);
    }
  }, 2000);

  // Also fire a burst of concurrent requests
  setTimeout(async () => {
    console.log(`\n🔥 [${SERVER_ID}] Firing burst of 5 concurrent requests...`);
    await Promise.all([
      makeRequest(100),
      makeRequest(101),
      makeRequest(102),
      makeRequest(103),
      makeRequest(104),
    ]);
  }, 5000);

  // Handle shutdown
  process.on('SIGINT', async () => {
    console.log(`\n\n🛑 [${SERVER_ID}] Shutting down...`);
    clearInterval(interval);

    // Print final metrics
    const metrics = runlimit.getMetrics();
    console.log('\nFinal Metrics:');
    console.log(`  Total requests: ${metrics.totalRequests}`);
    console.log(`  Successful: ${metrics.successfulRequests}`);
    console.log(`  Rate limited: ${metrics.rateLimitedRequests}`);
    console.log(`  Queued: ${metrics.queuedRequests}`);
    console.log(`  Throttle events: ${metrics.throttleEvents}`);
    console.log(`  Avg response time: ${metrics.avgResponseTimeMs.toFixed(2)}ms`);

    await runlimit.disconnect();
    console.log('Disconnected. Goodbye!');
    process.exit(0);
  });
}

main().catch(console.error);
