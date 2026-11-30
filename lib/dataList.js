const Redis = require('redis');
const Events = require('events');

const PutScript = [
  'redis.call(\'LPUSH\', KEYS[1], ARGV[1])',
  'redis.call(\'LTRIM\', KEYS[1], 0, tonumber(ARGV[2]) - 1)',
  'local size = redis.call(\'LLEN\', KEYS[1])',
  'redis.call(\'PUBLISH\', KEYS[2], size)',
  'return size',
].join('\n');

const GetScript = [
  'local payload = redis.call(\'RPOP\', KEYS[1])',
  'local size = redis.call(\'LLEN\', KEYS[1])',
  'redis.call(\'PUBLISH\', KEYS[2], size)',
  'return {payload or false, size}',
].join('\n');

function normalizeRedisConfig(redisConfig) {
  if (typeof redisConfig === 'string') {
    return { url: redisConfig };
  }

  const config = { ...redisConfig };

  if (config.url || config.socket) {
    return config;
  }

  const socket = {};

  if (config.host) {
    socket.host = config.host;
  }

  if (config.port) {
    socket.port = config.port;
  }
  delete config.host;
  delete config.port;
  config.socket = socket;
  return config;
}

class DataList extends Events {
  constructor(redisConfig, listConfig) {
    super();
    this.config = listConfig;
    this.size = null;
    const clientConfig = normalizeRedisConfig(redisConfig);
    this.redis = Redis.createClient(clientConfig);
    this.subscriber = this.redis.duplicate();

    [this.redis, this.subscriber].forEach((client) => {
      client.on('error', (err) => this.emit('redis_error', err));
    });

    this.ready = Promise.all([
      this.redis.connect(),
      this.subscriber.connect(),
    ]).then(() => this.subscriber.subscribe(this.config.sizeChannel, (message) => {
      const size = Number.parseInt(message, 10);

      if (!Number.isFinite(size) || size < 0) {
        return;
      }

      if (this.size !== size) {
        this.size = size;
        this.emit('size_change', size);
      }
    })).then(() => this.redis.lLen(this.config.listName))
      .then((size) => this.updateSize(size));
    this.ready.catch((err) => this.emit('redis_error', err));
  }

  log(msg) {
    this.emit('log', msg);
  }

  put(data, cb) {
    const callback = typeof cb === 'function' ? cb : () => {};
    let payload;

    try {
      payload = JSON.stringify(data);

      if (typeof payload !== 'string') {
        throw new TypeError('data must be JSON-serializable');
      }
    } catch (err) {
      callback(err);
      return;
    }

    this.ready.then(() => this.redis.eval(PutScript, {
      keys: [this.config.listName, this.config.sizeChannel],
      arguments: [payload, String(this.config.maxListSize)],
    })).then((size) => {
      this.updateSize(size);
      callback(null, payload);
    }).catch(callback);
  }

  get(cb) {
    const callback = typeof cb === 'function' ? cb : () => {};
    this.ready.then(() => this.redis.eval(GetScript, {
      keys: [this.config.listName, this.config.sizeChannel],
      arguments: [],
    })).then((results) => {
      const payload = results[0] === null ? null : JSON.parse(results[0]);
      this.updateSize(results[1]);
      callback(null, payload);
    }).catch(callback);
  }

  updateSize(size) {
    const parsedSize = Number.parseInt(size, 10);

    if (!Number.isFinite(parsedSize) || parsedSize < 0) {
      throw new Error('Redis returned an invalid list size');
    }

    if (this.size !== parsedSize) {
      this.size = parsedSize;
      this.emit('size_change', parsedSize);
    }
    this.emit('size', parsedSize);
    return parsedSize;
  }

  getLastSize() {
    return this.size;
  }

  getSize(cb) {
    const callback = typeof cb === 'function' ? cb : () => {};
    this.ready.then(() => this.redis.lLen(this.config.listName))
      .then((size) => {
        this.updateSize(size);
        callback(null, size);
      })
      .catch(callback);
  }

  close() {
    return Promise.all([this.redis.quit(), this.subscriber.quit()]);
  }
}

module.exports = DataList;
