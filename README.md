# distributed-weighted-queue

`distributed-weighted-queue` is a Redis-backed FIFO queue split into weighted
shards. It lets multiple Node.js processes add and consume work from the same
queue while favoring selected shards when choosing the next item.

For example, with weights `[10, 3, 1]`, when all three shards contain items,
the first shard is selected about ten times as often as the third, and the
second about three times as often as the third. Empty shards are skipped, so
the configured weights are applied proportionally among shards that currently
have items. A shard with weight `0` is never selected for reads.

Items in each shard are FIFO. Redis stores serialized JSON values, applies the
per-shard size limit atomically, and shares size updates with other queue
instances through Redis Pub/Sub.

## Requirements

- Node.js 20 or newer
- Redis 6 or newer, with scripting and Pub/Sub enabled

## Install

```sh
npm install distributed-weighted-queue
```

## Quick start

```js
const WeightedQueue = require('distributed-weighted-queue');

const queue = new WeightedQueue({
  redis: {
    url: process.env.REDIS_URL || 'redis://127.0.0.1:6379',
    // For a secured Redis deployment, use credentials and TLS, for example:
    // username: process.env.REDIS_USERNAME,
    // password: process.env.REDIS_PASSWORD,
    // socket: { tls: true },
  },
  weights: [10, 3, 1],
  maxSize: 10000, // maximum total capacity; divided evenly between shards
  baseKey: 'jobs', // namespace for this queue's Redis keys
});

queue.on('size_change', (size) => {
  console.log(`Approximate queue size: ${size}`);
});

queue.put(0, { task: 'high-priority' }, (err) => {
  if (err) throw err;

  queue.get((getErr, item, found) => {
    if (getErr) throw getErr;
    if (found) console.log('Received:', item);
  });
});

// On shutdown:
// await queue.close();
```

Every process that should share a queue must use the same Redis configuration,
`baseKey`, and `weights`.

## Configuration

| Option | Required | Description |
| --- | --- | --- |
| `redis` | Yes | Redis URL, or options accepted by the `redis` Node.js client. The legacy `{ host, port }` form is also supported. |
| `weights` | Yes | Non-empty array of finite, non-negative numbers. At least one weight must be positive. Each array position corresponds to a shard. |
| `maxSize` | No | Positive integer capacity, at least the number of shards. Defaults to `1000`. Capacity is divided evenly between shards; any remainder is unused. |
| `baseKey` | No | Redis key namespace. Defaults to `weightLists`. Use a distinct value for each logical queue. |

Weights are normalized internally to integer slot ranges. Very small positive
weights are rounded up to one slot, so extremely different weight ratios may
be approximated.

## API

### `queue.put(shard, item, callback)`

Adds a JSON-serializable item to the selected shard. The callback receives
`(err, serializedItem)` after Redis stores it. `shard` is a zero-based index
into `weights`.

### `queue.get(callback)`

Removes the next item from a weighted, non-empty shard. The callback receives
`(err, item, found)`. `found` distinguishes an empty queue from a queued JSON
`null` value:

- Empty queue: `(null, null, false)`
- Queued `null`: `(null, null, true)`
- Other queued value: `(null, value, true)`

### `queue.getSize()`

Returns the locally cached aggregate size. Updates from other processes arrive
asynchronously, so this value is approximate during concurrent operations.

### Events

- `size_change(size)` — aggregate cached size changed.
- `redis_error(err)` — a Redis client connection or initialization error.

### `queue.ready`

A Promise that resolves once all Redis clients are connected and initial shard
sizes are loaded. Operations wait for initialization automatically, but callers
can await `queue.ready` to know when the initial size is available.

### `queue.close()`

Returns a Promise that closes the queue's Redis connections. Call it during
application shutdown.

## Redis security

Do not commit Redis credentials. Use environment variables or a secrets
manager, enable TLS when connecting over an untrusted network, and restrict
the Redis ACL user to the queue's key namespace and required list, scripting,
and Pub/Sub commands.

## Development

```sh
npm test       # unit tests with a fake Redis client
npm run test:redis # integration checks against local Redis
npm run lint
```

Set `REDIS_URL` to use a non-default Redis address for the integration test.
