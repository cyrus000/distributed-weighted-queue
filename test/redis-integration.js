/* eslint-disable no-console */
const assert = require('assert');
const Redis = require('redis');
const WeightedQueue = require('..');

function invoke(target, method, ...args) {
  return new Promise((resolve, reject) => {
    args.push((err, value, found) => {
      if (err) {
        reject(err);
        return;
      }
      resolve({ value, found });
    });
    target[method](...args);
  });
}

function waitForSize(queue, expected) {
  if (queue.getSize() === expected) {
    return Promise.resolve();
  }
  return new Promise((resolve, reject) => {
    let timeout;

    function onSize(size) {
      if (size === expected) {
        clearTimeout(timeout);
        queue.removeListener('size_change', onSize);
        resolve();
      }
    }
    timeout = setTimeout(() => {
      queue.removeListener('size_change', onSize);
      reject(new Error(`timed out waiting for queue size ${expected}`));
    }, 3000);
    queue.on('size_change', onSize);
  });
}

async function run() {
  const redisUrl = process.env.REDIS_URL || 'redis://127.0.0.1:6379';
  const baseKey = `distributed-weighted-queue:integration:${process.pid}:${Date.now()}`;
  const admin = Redis.createClient({ url: redisUrl });
  let first;
  let second;

  await admin.connect();
  try {
    const config = {
      redis: { url: redisUrl },
      baseKey,
      maxSize: 4,
      weights: [2, 1],
    };
    first = new WeightedQueue(config);
    second = new WeightedQueue(config);
    await Promise.all([first.ready, second.ready]);

    const nullPut = await invoke(first, 'put', 0, null);
    assert.strictEqual(nullPut.value, 'null');
    const nullItem = await invoke(first, 'get');
    assert.strictEqual(nullItem.value, null);
    assert.strictEqual(nullItem.found, true);

    const waitForPeerUpdate = waitForSize(second, 2);
    await invoke(first, 'put', 0, 'oldest');
    await invoke(first, 'put', 0, 'middle');
    await invoke(first, 'put', 0, 'newest');
    await waitForPeerUpdate;
    assert.strictEqual(first.getSize(), 2);
    assert.strictEqual(second.getSize(), 2);

    const firstItem = await invoke(first, 'get');
    const secondItem = await invoke(first, 'get');
    assert.deepStrictEqual([firstItem.value, secondItem.value], ['middle', 'newest']);
    assert.strictEqual(firstItem.found, true);
    assert.strictEqual(secondItem.found, true);
    await waitForSize(second, 0);
    assert.strictEqual(second.getSize(), 0);

    console.log('Redis integration checks passed');
  } finally {
    await Promise.all([
      first ? first.close() : Promise.resolve(),
      second ? second.close() : Promise.resolve(),
    ]);
    const keys = await admin.keys(`${baseKey}:*`);

    if (keys.length > 0) {
      await admin.del(keys);
    }
    await admin.quit();
  }
}

run().catch((err) => {
  console.error(err.stack);
  process.exitCode = 1;
});
