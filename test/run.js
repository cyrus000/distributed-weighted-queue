/* eslint-disable class-methods-use-this, global-require, no-console, no-underscore-dangle */
const assert = require('assert');
const EventEmitter = require('events');
const Module = require('module');

const originalLoad = Module._load;
const stores = {};
const channels = {};
const versions = {};
let connectionCount = 0;
const redisControl = {
  multiError: null,
  lengthError: null,
  publishError: null,
};

function storeFor(key) {
  if (!stores[key]) {
    stores[key] = [];
  }

  return stores[key];
}

class FakeRedisClient extends EventEmitter {
  constructor() {
    super();
    this.subscriptions = [];
  }

  duplicate() {
    connectionCount += 1;
    return new FakeRedisClient();
  }

  subscribe(channel, listener) {
    this.subscriptions.push(channel);

    if (!channels[channel]) {
      channels[channel] = [];
    }
    channels[channel].push(listener);
    return Promise.resolve();
  }

  eval(script, options) {
    const listName = options.keys[0];
    const list = storeFor(listName);
    const isRead = script.indexOf('GET') !== -1;

    if (isRead) {
      if (redisControl.lengthError) {
        return Promise.reject(redisControl.lengthError);
      }
      return Promise.resolve([
        String(versions[options.keys[1]] || 0),
        list.length,
      ]);
    }

    if (redisControl.multiError || redisControl.publishError) {
      return Promise.reject(redisControl.multiError || redisControl.publishError);
    }

    const channel = options.keys[1];
    const versionName = options.keys[2];
    let payload = null;
    let found = false;

    if (script.indexOf('LPUSH') !== -1) {
      list.unshift(options.arguments[0]);
      stores[listName] = list.slice(0, Number(options.arguments[1]));
    } else {
      payload = list.pop() || null;
      found = payload !== null;
    }

    const size = storeFor(listName).length;
    versions[versionName] = (versions[versionName] || 0) + 1;
    (channels[channel] || []).forEach((listener) => {
      listener(`${size}:${versions[versionName]}`, channel);
    });
    return Promise.resolve(script.indexOf('LPUSH') !== -1
      ? [versions[versionName], size]
      : [payload, size, found ? 1 : 0, versions[versionName]]);
  }

  connect() {
    return Promise.resolve();
  }

  quit() {
    return Promise.resolve('OK');
  }

  lLen(key) {
    if (redisControl.lengthError) {
      return Promise.reject(redisControl.lengthError);
    }

    return Promise.resolve(storeFor(key).length);
  }
}

const fakeRedis = {
  createClient() {
    connectionCount += 1;
    return new FakeRedisClient();
  },
};

Module._load = function loadWithFakeRedis(request, parent, isMain) {
  if (request === 'redis') {
    return fakeRedis;
  }
  return originalLoad.call(this, request, parent, isMain);
};

const DataList = require('../lib/dataList');
const Slots = require('../lib/slots');

const DataListPath = require.resolve('../lib/dataList');
delete require.cache[DataListPath];
const dataListModule = require.cache[DataListPath];

function loadQueueWithDataList(DataListClass) {
  require.cache[DataListPath] = {
    id: DataListPath,
    filename: DataListPath,
    loaded: true,
    exports: DataListClass,
  };
  delete require.cache[require.resolve('../lib/distributedWeightedQueueing')];
  return require('../lib/distributedWeightedQueueing');
}

const DistributedWeightedQueueing = loadQueueWithDataList(DataList);

let passed = 0;
const tests = [];

function test(name, fn) {
  tests.push({ name, fn });
}

function resetRedis() {
  connectionCount = 0;
  Object.keys(stores).forEach((key) => delete stores[key]);
  Object.keys(channels).forEach((key) => delete channels[key]);
  Object.keys(versions).forEach((key) => delete versions[key]);
  redisControl.multiError = null;
  redisControl.lengthError = null;
  redisControl.publishError = null;
}

function makeQueue(weights, options) {
  return new DistributedWeightedQueueing({
    redis: {},
    weights,
    ...options,
  });
}

function invoke(target, method, ...args) {
  return new Promise((resolve) => {
    args.push((err, value, found) => resolve({ err, value, found }));
    target[method](...args);
  });
}

test('Slots maps each half-open slot range to its list', () => {
  const slots = new Slots();
  const first = {};
  const second = {};
  slots.addSlots(0, 2, first);
  slots.addSlots(2, 3, second);
  assert.strictEqual(slots.getList(0), first);
  assert.strictEqual(slots.getList(1), first);
  assert.strictEqual(slots.getList(2), second);
  assert.strictEqual(slots.getList(3), undefined);
});

test('constructor normalizes weights, applies defaults and creates shard configs', () => {
  resetRedis();
  const queue = makeQueue([10, 3, 2, 1], { maxSize: 100, baseKey: 'test' });
  assert.deepStrictEqual(queue.normalizedWeights, [100, 30, 20, 10]);
  assert.strictEqual(queue.totalWeight, 160);
  assert.strictEqual(queue.maxShardSize, 25);
  assert.strictEqual(connectionCount, 8);
  assert.strictEqual(queue.generateListConfig(2).listName, 'test:l:listName::2');
  assert.strictEqual(queue.generateListConfig(2).sizeChannel, 'test:channelSize:2');
  assert.strictEqual(queue.generateListConfig(2).versionName, 'test:version:2');

  const defaults = makeQueue([1]);
  assert.strictEqual(defaults.config.baseKey, 'weightLists');
  assert.strictEqual(defaults.config.maxSize, 1000);
});

test('weight normalization floors proportions and supports a zero weight', () => {
  resetRedis();
  const queue = makeQueue([7, 1, 0], { maxSize: 90 });
  assert.deepStrictEqual(queue.normalizedWeights, [100, 14, 0]);
  assert.strictEqual(queue.totalWeight, 114);
});

test('constructor rejects invalid Redis and weight configuration', () => {
  assert.throws(() => new DistributedWeightedQueueing(), TypeError);
  assert.throws(() => makeQueue([], { maxSize: 10 }), TypeError);
  assert.throws(() => makeQueue([0, 0], { maxSize: 10 }), TypeError);
  assert.throws(() => makeQueue([1, NaN], { maxSize: 10 }), TypeError);
  assert.throws(() => makeQueue([-1, 2], { maxSize: 10 }), TypeError);
  assert.throws(() => makeQueue([1, 2], { maxSize: 1 }), TypeError);
  assert.throws(() => new DistributedWeightedQueueing({ weights: [1], redis: null }), TypeError);
});

test('DataList serializes, caps and retrieves FIFO values while publishing sizes', () => {
  resetRedis();
  const list = new DataList({}, {
    listName: 'items',
    sizeChannel: 'sizes',
    versionName: 'items:version',
    maxListSize: 1,
  });
  const sizes = [];
  list.on('size', (size) => sizes.push(size));

  return invoke(list, 'put', { value: 1 }).then((firstPut) => {
    assert.ifError(firstPut.err);
    return invoke(list, 'put', { value: 2 });
  }).then((secondPut) => {
    assert.ifError(secondPut.err);
    assert.strictEqual(list.getLastSize(), 1);
    return Promise.all([
      invoke(list, 'get'),
      invoke(list, 'get'),
      invoke(list, 'get'),
    ]);
  }).then((gets) => {
    gets.forEach((result) => assert.ifError(result.err));
    assert.deepStrictEqual(gets.map((result) => result.value), [
      { value: 2 },
      null,
      null,
    ]);
    assert.deepStrictEqual(sizes, [0, 1, 1, 0]);
    return invoke(list, 'put', null);
  })
    .then((putResult) => {
      assert.ifError(putResult.err);
      return invoke(list, 'get');
    })
    .then((getResult) => {
      assert.ifError(getResult.err);
      assert.strictEqual(getResult.value, null);
      assert.strictEqual(getResult.found, true);
    });
});

test('DataList reports serialization, Redis command and publish errors', () => {
  resetRedis();
  const list = new DataList({}, {
    listName: 'errors',
    sizeChannel: 'error-sizes',
    versionName: 'errors:version',
    maxListSize: 5,
  });

  const circular = {};
  circular.self = circular;
  return invoke(list, 'put', circular).then((result) => {
    assert(result.err instanceof TypeError);

    redisControl.multiError = new Error('multi failed');
    return Promise.all([
      invoke(list, 'put', 'value'),
      invoke(list, 'get'),
    ]);
  }).then((results) => {
    results.forEach((result) => assert.strictEqual(result.err, redisControl.multiError));
    redisControl.multiError = null;

    redisControl.publishError = new Error('publish failed');
    return invoke(list, 'put', 'value');
  }).then((result) => {
    assert.strictEqual(result.err, redisControl.publishError);
    redisControl.publishError = null;

    redisControl.lengthError = new Error('length failed');
    return invoke(list, 'getSize');
  })
    .then((result) => {
      assert.strictEqual(result.err, redisControl.lengthError);
      redisControl.lengthError = null;
    });
});

test('DataList reports invalid JSON from a stored Redis value', () => {
  resetRedis();
  const list = new DataList({}, {
    listName: 'invalid',
    sizeChannel: 'invalid-sizes',
    versionName: 'invalid:version',
    maxListSize: 5,
  });
  stores.invalid = ['not-json'];
  return invoke(list, 'get').then((result) => {
    assert(result.err instanceof SyntaxError);
  });
});

test('queue puts into the requested shard and reports aggregate sizes', () => {
  resetRedis();
  const queue = makeQueue([2, 1], { maxSize: 30 });
  const observed = [];
  queue.on('size_change', (size) => observed.push(size));

  return invoke(queue, 'put', 1, 'second').then((result) => {
    assert.ifError(result.err);
    assert.strictEqual(queue.getSize(), 1);
    assert(observed.length > 0);
    return invoke(queue, 'put', 0, 'first');
  }).then((result) => {
    assert.ifError(result.err);
    assert.strictEqual(queue.getSize(), 2);
    assert.strictEqual(queue.activeTotalWeight, queue.totalWeight);
    queue.shards[0].updateSize(0, 0, true);
    assert.strictEqual(queue.getSize(), 2);
    return invoke(queue, 'put', 2, 'invalid');
  }).then((result) => {
    assert(result.err instanceof RangeError);
  });
});

test('queue returns null when empty and samples only active shards', () => {
  resetRedis();
  const queue = makeQueue([1, 1], { maxSize: 20 });
  queue.ready = Promise.resolve();

  return invoke(queue, 'get').then((emptyResult) => {
    assert.ifError(emptyResult.err);
    assert.strictEqual(emptyResult.value, null);

    const populated = {
      getLastSize: () => 1,
      get(cb) { cb(null, 'found', true); },
    };
    queue.shards[1] = populated;
    queue.shardSizes[1] = 1;
    queue.totalSize = 1;
    queue.rebuildActiveLookup();
    queue.getRandomSlot = () => 0;
    return invoke(queue, 'get').then((result) => {
      assert.ifError(result.err);
      assert.strictEqual(result.value, 'found');
      assert.strictEqual(result.found, true);
      assert.strictEqual(queue.activeTotalWeight, queue.normalizedWeights[1]);
    });
  });
});

test('queue propagates shard errors and retries stale empty reads', () => {
  resetRedis();
  const queue = makeQueue([1], { maxSize: 10 });
  queue.ready = Promise.resolve();
  const failure = new Error('get failed');
  queue.shards[0] = {
    getLastSize: () => 1,
    close() { return Promise.resolve(); },
    get(cb) {
      cb(failure);
    },
  };
  queue.shardSizes[0] = 1;
  queue.totalSize = 1;
  queue.rebuildActiveLookup();

  return invoke(queue, 'get').then((result) => {
    assert.strictEqual(result.err, failure);

    let reads = 0;
    queue.shards[0] = {
      get(cb) {
        reads += 1;
        cb(null, null);
      },
      getSize(cb) {
        queue.shardSizes[0] = 0;
        queue.totalSize = 0;
        queue.rebuildActiveLookup();
        cb(null, 0);
      },
    };
    queue.rebuildActiveLookup();
    return invoke(queue, 'get').then((emptyResult) => {
      assert.ifError(emptyResult.err);
      assert.strictEqual(emptyResult.value, null);
      assert.strictEqual(reads, 1);
    });
  });
});

function runNext(index) {
  if (index >= tests.length) {
    Module._load = originalLoad;
    require.cache[DataListPath] = dataListModule;
    console.log(`${passed} tests passed`);
    return;
  }

  const current = tests[index];
  try {
    Promise.resolve(current.fn()).then(() => {
      passed += 1;
      console.log(`ok - ${current.name}`);
      runNext(index + 1);
    }).catch((err) => {
      Module._load = originalLoad;
      require.cache[DataListPath] = dataListModule;
      console.error(`not ok - ${current.name}`);
      console.error(err.stack);
      process.exitCode = 1;
    });
  } catch (err) {
    Module._load = originalLoad;
    require.cache[DataListPath] = dataListModule;
    console.error(`not ok - ${current.name}`);
    console.error(err.stack);
    process.exitCode = 1;
  }
}

runNext(0);
