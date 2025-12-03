/**
 * Example: Priority queue demonstration
 *
 * This example shows how requests with different priorities are handled
 * when rate limits are hit.
 */

import { RunLimit, wrapOpenAI, Priority } from 'runlimit';
import OpenAI from 'openai';

async function main() {
  const runlimit = new RunLimit({
    redis: {
      host: process.env.REDIS_HOST || 'localhost',
      port: parseInt(process.env.REDIS_PORT || '6379', 10),
    },
    instanceId: 'priority-example',
    enableMetrics: true,
  });

  // Track queue order
  const processedOrder: string[] = [];

  runlimit.on('throttled', (info) => {
    console.log(`\n🚫 Rate limited! Queue depth: ${info.queueDepth}`);
  });

  runlimit.on('queued', (info) => {
    console.log(`📥 Queued: ${info.requestId.substring(0, 12)}... (priority: ${Priority[info.priority]}, position: ${info.position + 1})`);
  });

  runlimit.on('dequeued', (info) => {
    console.log(`📤 Processing: ${info.requestId.substring(0, 12)}... (priority: ${Priority[info.priority]})`);
    processedOrder.push(`${Priority[info.priority]}`);
  });

  await runlimit.connect();
  console.log('Connected to Redis\n');

  const openai = new OpenAI({ apiKey: process.env.OPENAI_API_KEY });

  // Create wrapper with different priorities
  const lowPriorityClient = wrapOpenAI(runlimit, openai, {
    defaultPriority: Priority.LOW,
  });

  const normalPriorityClient = wrapOpenAI(runlimit, openai, {
    defaultPriority: Priority.NORMAL,
  });

  const highPriorityClient = wrapOpenAI(runlimit, openai, {
    defaultPriority: Priority.HIGH,
  });

  const criticalPriorityClient = wrapOpenAI(runlimit, openai, {
    defaultPriority: Priority.CRITICAL,
  });

  console.log('Simulating rate limit scenario with mixed priority requests...\n');

  // First, manually trigger a throttle to simulate rate limiting
  // In real usage, this happens automatically when you hit 429 errors
  await runlimit['reportRateLimit'](
    { provider: 'openai', model: 'gpt-3.5-turbo', endpoint: 'chat.completions.create' },
    { status: 429, message: 'Rate limit exceeded', headers: { 'retry-after': '10' } },
    'openai'
  );

  console.log('Throttle simulated for 10 seconds. Queueing requests with different priorities...\n');

  // Fire requests with different priorities in mixed order
  // They should be processed in priority order when throttle clears
  const requests = [
    { name: 'Low #1', client: lowPriorityClient, priority: 'LOW' },
    { name: 'Normal #1', client: normalPriorityClient, priority: 'NORMAL' },
    { name: 'Low #2', client: lowPriorityClient, priority: 'LOW' },
    { name: 'Critical #1', client: criticalPriorityClient, priority: 'CRITICAL' },
    { name: 'High #1', client: highPriorityClient, priority: 'HIGH' },
    { name: 'Normal #2', client: normalPriorityClient, priority: 'NORMAL' },
    { name: 'Critical #2', client: criticalPriorityClient, priority: 'CRITICAL' },
    { name: 'High #2', client: highPriorityClient, priority: 'HIGH' },
  ];

  console.log('Queuing order:');
  requests.forEach(r => console.log(`  ${r.name} (${r.priority})`));
  console.log('\nExpected processing order: CRITICAL, CRITICAL, HIGH, HIGH, NORMAL, NORMAL, LOW, LOW\n');

  // Queue all requests
  const promises = requests.map((r) =>
    r.client.chat.completions.create({
      model: 'gpt-3.5-turbo',
      messages: [{ role: 'user', content: `Say "${r.name}"` }],
      max_tokens: 10,
    }).then(response => {
      console.log(`✅ ${r.name}: ${response.choices[0]?.message?.content}`);
      return r.name;
    }).catch(error => {
      console.log(`❌ ${r.name}: ${error.message}`);
      return null;
    })
  );

  // Wait a moment for all to queue
  await new Promise(resolve => setTimeout(resolve, 1000));

  // Check queue stats
  const stats = runlimit.getQueueStats();
  console.log(`\nQueue stats: ${stats.totalQueued} requests waiting\n`);

  // Clear throttle to process queue
  console.log('Clearing throttle to process queue...\n');
  await runlimit.clearThrottle({
    provider: 'openai',
    model: 'gpt-3.5-turbo',
    endpoint: 'chat.completions.create',
  });

  // Wait for all requests to complete
  await Promise.all(promises);

  console.log('\n' + '═'.repeat(50));
  console.log('Actual processing order:', processedOrder.join(' → '));

  const metrics = runlimit.getMetrics();
  console.log(`\nMetrics:`);
  console.log(`  Total requests: ${metrics.totalRequests}`);
  console.log(`  Queued: ${metrics.queuedRequests}`);
  console.log(`  Dequeued: ${metrics.dequeuedRequests}`);

  await runlimit.disconnect();
  console.log('\nDone!');
}

main().catch(console.error);
