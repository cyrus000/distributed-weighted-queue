# distributed-weighted-queue

`distributed-weighted-queue` is a Redis-backed FIFO queue divided into weighted
shards. Multiple Node.js processes can add and consume work from the same
queue. When choosing an item, the queue favors shards with higher weights.

For example, with weights `[10, 3, 1]`, when all three shards contain items,
the first shard is selected about ten times as often as the third, and the
second about three times as often as the third. Empty shards are skipped, so
the configured weights are applied proportionally among shards that currently
have items. A shard with weight `0` is never selected for reads.

Items are retrieved in FIFO order within each shard. Redis stores each item as
JSON, enforces the per-shard size limit atomically, and broadcasts size updates
to other queue instances through Pub/Sub.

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
    // For a secured Redis deployment, configure credentials and TLS, for example:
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

Every process that shares a queue must connect to the same Redis deployment
and use the same `baseKey` and `weights`. Use a different `baseKey` for each
independent queue.

## Configuration

| Option | Required | Description |
| --- | --- | --- |
| `redis` | Yes | A Redis URL or options object accepted by the `redis` Node.js client. The `{ host, port }` form is also supported. |
| `weights` | Yes | A non-empty array of finite, non-negative numbers. At least one weight must be greater than zero. Each array position defines one shard. |
| `maxSize` | No | Positive integer capacity, at least the number of shards. Defaults to `1000`. The capacity is divided evenly among shards; any remainder is unused. |
| `baseKey` | No | Redis key namespace. Defaults to `weightLists`. Choose a unique value for each independent queue. |

Weights are normalized internally to integer slot ranges. Very small positive
weights are rounded up to one slot, so extremely different weight ratios may
be approximated.

## API

### `queue.put(shard, item, callback)`

Adds a JSON-serializable item to the selected shard. `shard` is a zero-based
index into `weights`. The optional callback receives
`(err, serializedItem)` after Redis stores the item; `serializedItem` is the
JSON string written to Redis.

### `queue.get(callback)`

Removes an item from a weighted, non-empty shard. The required callback
receives `(err, item, found)`. The `found` flag distinguishes an empty queue
from a queued JSON `null` value:

- Empty queue: `(null, null, false)`
- Queued `null`: `(null, null, true)`
- Other queued value: `(null, value, true)`

### `queue.getSize()`

Returns the locally cached aggregate size. Updates from other processes arrive
asynchronously, so the value can briefly be stale while processes are changing
the queue concurrently. Await `queue.ready` before relying on the initial size.

### Events

- `size_change(size)` — the locally cached aggregate size changed. Updates
  originating in other processes are delivered asynchronously.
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
