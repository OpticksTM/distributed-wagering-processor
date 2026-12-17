import { createRuntime } from '../src/runtime';

const runtime = await createRuntime();
const deadline = Date.now() + 9000;
let [message] = await runtime.transport.receive();
while (!message && Date.now() < deadline) {
  [message] = await runtime.transport.receive();
}
if (!message) throw new Error('Expected a real SQS message');

const result = await runtime.consumer.process(message);
console.log(JSON.stringify({ event: 'committed_before_ack', transactionId: result.transactionId }));

// The test controller kills this process after the financial transaction has committed.
setInterval(() => {}, 1000);
