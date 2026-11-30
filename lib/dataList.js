const Redis = require('redis');
const Events = require('events');

const PutScript = [
  'redis.call(\'LPUSH\', KEYS[1], ARGV[1])',
  'redis.call(\'LTRIM\', KEYS[1], 0, tonumber(ARGV[2]) - 1)',
  'local size = redis.call(\'LLEN\', KEYS[1])',
  'local version = redis.call("INCR", KEYS[3])',
  'redis.call("PUBLISH", KEYS[2], tostring(size) .. ":" .. tostring(version))',
  'return {version, size}',
].join('\n');

const GetScript = [
  'local payload = redis.call(\'RPOP\', KEYS[1])',
  'local size = redis.call(\'LLEN\', KEYS[1])',
  'local version = redis.call("INCR", KEYS[3])',
  'redis.call("PUBLISH", KEYS[2], tostring(size) .. ":" .. tostring(version))',
  'return {payload or false, size, payload and 1 or 0, version}',
].join('\n');

const ReadStateScript = [
  'local version = redis.call("GET", KEYS[2]) or "0"',
  'local size = redis.call(\'LLEN\', KEYS[1])',
  'return {version, size}',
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
    this.version = -1;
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
      const parts = message.split(':').map(Number);

      if (parts.length === 1 && Number.isSafeInteger(parts[0]) && parts[0] >= 0) {
        this.readState().then(([version, size]) => this.updateSize(size, version))
          .catch((err) => this.emit('redis_error', err));
        return;
      }

      const [size, version] = parts;

      if (parts.length !== 2 || !Number.isSafeInteger(size) || size < 0
        || !Number.isSafeInteger(version) || version < 0) {
        return;
      }

      this.updateSize(size, version);
    })).then(() => this.readState())
      .then(([version, size]) => this.updateSize(size, version, true));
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
      keys: [this.config.listName, this.config.sizeChannel, this.config.versionName],
      arguments: [payload, String(this.config.maxListSize)],
    })).then(([version, size]) => {
      this.updateSize(size, version, true);
      callback(null, payload);
    }).catch(callback);
  }

  get(cb) {
    const callback = typeof cb === 'function' ? cb : () => {};
    this.ready.then(() => this.redis.eval(GetScript, {
      keys: [this.config.listName, this.config.sizeChannel, this.config.versionName],
      arguments: [],
    })).then((results) => {
      const payload = results[0] === null ? null : JSON.parse(results[0]);
      const found = results[2] === 1;
      this.updateSize(results[1], results[3], true);
      callback(null, payload, found);
    }).catch(callback);
  }

  updateSize(size, version, emitSizeEvent) {
    const parsedSize = Number.parseInt(size, 10);
    const parsedVersion = Number.parseInt(version, 10);

    if (!Number.isFinite(parsedSize) || parsedSize < 0) {
      throw new Error('Redis returned an invalid list size');
    }

    if (!Number.isSafeInteger(parsedVersion) || parsedVersion < 0
      || parsedVersion < this.version) {
      return this.size;
    }

    this.version = parsedVersion;

    if (this.size !== parsedSize) {
      this.size = parsedSize;
      this.emit('size_change', parsedSize);
    }

    if (emitSizeEvent) {
      this.emit('size', parsedSize);
    }
    return parsedSize;
  }

  readState() {
    return this.redis.eval(ReadStateScript, {
      keys: [this.config.listName, this.config.versionName],
      arguments: [],
    });
  }

  getLastSize() {
    return this.size;
  }

  getSize(cb) {
    const callback = typeof cb === 'function' ? cb : () => {};
    this.ready.then(() => this.readState()).then(([version, size]) => {
      this.updateSize(size, version, true);
      callback(null, this.size);
    })
      .catch(callback);
  }

  close() {
    return Promise.all([this.redis.quit(), this.subscriber.quit()]);
  }
}

module.exports = DataList;
