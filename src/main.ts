import { startApp } from './runtime';

const app = await startApp();
app.metrics.log('info', 'service_ready');
console.log(JSON.stringify({ event: 'http_listening', url: app.url }));

let stopping = false;
async function stop() {
  if (stopping) return;
  stopping = true;
  try {
    await app.close();
  } catch {
    app.metrics.log('error', 'shutdown_failed');
    process.exitCode = 1;
  }
}

process.on('SIGTERM', () => void stop());
process.on('SIGINT', () => void stop());
