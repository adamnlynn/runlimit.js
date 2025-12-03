/**
 * Example: Using runlimit with Azure OpenAI
 *
 * This example demonstrates how to wrap an Azure OpenAI client with runlimit.
 */

import { RunLimit, wrapAzure, Priority } from 'runlimit';
import { OpenAIClient, AzureKeyCredential } from '@azure/openai';

async function main() {
  // Initialize RunLimit with Redis connection
  const runlimit = new RunLimit({
    redis: {
      host: process.env.REDIS_HOST || 'localhost',
      port: parseInt(process.env.REDIS_PORT || '6379', 10),
    },
    instanceId: `azure-example-${process.pid}`,
    enableMetrics: true,
  });

  // Set up event listeners
  runlimit.on('throttled', (info) => {
    console.log(`🚫 Rate limited: ${info.key.model}/${info.key.endpoint}`);
    console.log(`   Retry after: ${info.retryAfterSeconds}s`);
  });

  runlimit.on('unthrottled', (key) => {
    console.log(`✅ Throttle cleared: ${key.model}/${key.endpoint}`);
  });

  // Connect to Redis
  console.log('Connecting to Redis...');
  await runlimit.connect();
  console.log('Connected!\n');

  // Wrap the Azure OpenAI client
  const client = wrapAzure(
    runlimit,
    new OpenAIClient(
      process.env.AZURE_OPENAI_ENDPOINT!,
      new AzureKeyCredential(process.env.AZURE_OPENAI_KEY!)
    ),
    {
      defaultPriority: Priority.NORMAL,
      maxRetries: 3,
    }
  );

  // Get your deployment name from environment
  const deploymentName = process.env.AZURE_OPENAI_DEPLOYMENT || 'gpt-4';

  // Example 1: Chat completion
  console.log('Example 1: Chat completion');
  console.log('─'.repeat(40));

  try {
    const response = await client.getChatCompletions(deploymentName, [
      { role: 'user', content: 'Say "Hello from Azure!"' },
    ]);

    console.log('Response:', response.choices[0]?.message?.content);
  } catch (error) {
    console.error('Error:', error);
  }

  // Example 2: Multiple requests
  console.log('\nExample 2: Multiple requests');
  console.log('─'.repeat(40));

  const questions = [
    'What is Azure?',
    'What is OpenAI?',
    'What is Redis?',
  ];

  try {
    for (const question of questions) {
      const response = await client.getChatCompletions(deploymentName, [
        { role: 'user', content: question },
      ], { maxTokens: 50 });

      console.log(`Q: ${question}`);
      console.log(`A: ${response.choices[0]?.message?.content}\n`);
    }
  } catch (error) {
    console.error('Error:', error);
  }

  // Print metrics
  const metrics = runlimit.getMetrics();
  console.log('\n' + '═'.repeat(40));
  console.log('Metrics:');
  console.log(`  Total requests: ${metrics.totalRequests}`);
  console.log(`  Successful: ${metrics.successfulRequests}`);
  console.log(`  Rate limited: ${metrics.rateLimitedRequests}`);

  // Graceful shutdown
  await runlimit.disconnect();
  console.log('\nDone!');
}

main().catch(console.error);
