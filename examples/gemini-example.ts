/**
 * Example: Using runlimit with Google Gemini
 *
 * This example demonstrates how to wrap a Gemini client with runlimit.
 */

import { RunLimit, wrapGoogleGenerativeAI, wrapGemini, Priority } from 'runlimit';
import { GoogleGenerativeAI } from '@google/generative-ai';

async function main() {
  // Initialize RunLimit with Redis connection
  const runlimit = new RunLimit({
    redis: {
      host: process.env.REDIS_HOST || 'localhost',
      port: parseInt(process.env.REDIS_PORT || '6379', 10),
    },
    instanceId: `gemini-example-${process.pid}`,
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

  // Method 1: Wrap the entire GoogleGenerativeAI client
  // This automatically wraps any models you create
  console.log('Method 1: Wrap GoogleGenerativeAI SDK');
  console.log('─'.repeat(40));

  const genAI = wrapGoogleGenerativeAI(
    runlimit,
    new GoogleGenerativeAI(process.env.GOOGLE_API_KEY!),
    {
      defaultPriority: Priority.NORMAL,
      maxRetries: 3,
    }
  );

  // Models created from wrapped SDK are automatically wrapped
  const model = genAI.getGenerativeModel({ model: 'gemini-pro' });

  try {
    const result = await model.generateContent('Say "Hello from Gemini!"');
    console.log('Response:', result.response.text());
  } catch (error) {
    console.error('Error:', error);
  }

  // Method 2: Wrap individual models
  console.log('\nMethod 2: Wrap individual model');
  console.log('─'.repeat(40));

  const genAI2 = new GoogleGenerativeAI(process.env.GOOGLE_API_KEY!);
  const wrappedModel = wrapGemini(
    runlimit,
    genAI2.getGenerativeModel({ model: 'gemini-pro' }),
    {
      modelName: 'gemini-pro',
      defaultPriority: Priority.HIGH,
    }
  );

  try {
    const result = await wrappedModel.generateContent('What is 2+2?');
    console.log('Response:', result.response.text());
  } catch (error) {
    console.error('Error:', error);
  }

  // Example 3: Chat conversation
  console.log('\nExample 3: Chat conversation');
  console.log('─'.repeat(40));

  try {
    const chat = model.startChat({
      history: [
        { role: 'user', parts: [{ text: 'Hello, I am learning about AI.' }] },
        { role: 'model', parts: [{ text: 'Great! I\'d be happy to help you learn about AI. What would you like to know?' }] },
      ],
    });

    const result = await chat.sendMessage('What is a neural network?');
    console.log('Response:', result.response.text().substring(0, 200) + '...');
  } catch (error) {
    console.error('Error:', error);
  }

  // Example 4: Multiple concurrent requests
  console.log('\nExample 4: Multiple concurrent requests');
  console.log('─'.repeat(40));

  const prompts = [
    'Name a fruit.',
    'Name a color.',
    'Name an animal.',
  ];

  try {
    const results = await Promise.all(
      prompts.map((prompt) => model.generateContent(prompt))
    );

    results.forEach((result, i) => {
      console.log(`Prompt: ${prompts[i]}`);
      console.log(`Response: ${result.response.text()}\n`);
    });
  } catch (error) {
    console.error('Error:', error);
  }

  // Print metrics
  const metrics = runlimit.getMetrics();
  console.log('═'.repeat(40));
  console.log('Metrics:');
  console.log(`  Total requests: ${metrics.totalRequests}`);
  console.log(`  Successful: ${metrics.successfulRequests}`);
  console.log(`  Rate limited: ${metrics.rateLimitedRequests}`);
  console.log(`  Avg response time: ${metrics.avgResponseTimeMs.toFixed(2)}ms`);

  // Graceful shutdown
  await runlimit.disconnect();
  console.log('\nDone!');
}

main().catch(console.error);
