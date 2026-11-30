const Events = require('events');
const DataList = require('./dataList');
const Slots = require('./slots');

const DefaultBaseKey = 'weightLists';
const DefaultMaxSize = 1000;

class DistributedWeightedQueueing extends Events {
  /**
   *
   * @param {object} config
   * @param {object} config.redis
   * @param {string} config.redis.host
   * @param {number} config.redis.port
   * @param {string} [config.baseKey]
   * @param {number} [config.maxSize]
   * @param {Array} config.weights //weights for each shard
   */
  constructor(config) {
    super();

    if (!config || typeof config !== 'object' || !Array.isArray(config.weights)
      || config.weights.length === 0) {
      throw new TypeError('config.weights must be a non-empty array');
    }

    if (!config.redis || (typeof config.redis !== 'object'
      && typeof config.redis !== 'string')) {
      throw new TypeError('config.redis must be a Redis URL or options object');
    }

    this.totalWeight = 0;
    this.generateWeightsShards(config.weights);
    this.shardsLength = config.weights.length;
    this.shards = [];
    this.shardSizes = new Array(this.shardsLength).fill(0);
    this.totalSize = 0;
    this.activeTotalWeight = 0;
    this.activeLookup = new Slots();
    this.config = { ...config };
    this.config.baseKey = config.baseKey || DefaultBaseKey;
    this.config.maxSize = config.maxSize === undefined ? DefaultMaxSize : config.maxSize;

    if (!Number.isSafeInteger(this.config.maxSize) || this.config.maxSize < this.shardsLength) {
      throw new TypeError('config.maxSize must be an integer at least as large as the shard count');
    }
    this.maxShardSize = Math.floor(this.config.maxSize / this.shardsLength);
    this.setupLists(config.redis);
    this.ready = Promise.all(this.shards.map((shard) => shard.ready));
  }

  /**
   * get total size of queue
   * @returns {number}
   */
  getSize() {
    return this.totalSize;
  }

  /**
   * get random slot
   *
   * @returns {number}
   */
  getRandomSlot() {
    return Math.floor(Math.random() * this.activeTotalWeight);
  }

  /**
   *
   * @param {number} shard
   * @param {*} data
   * @param {function} cb
     */
  put(shard, data, cb) {
    const callback = typeof cb === 'function' ? cb : () => {};

    if (!Number.isInteger(shard) || shard < 0 || shard >= this.shardsLength) {
      callback(new RangeError('shard must be a valid shard index'));
      return;
    }
    this.shards[shard].put(data, callback);
  }

  /**
   * get the last item added from one of the queues
   *
   * @param {function} cb
   */
  get(cb) {
    if (typeof cb !== 'function') {
      throw new TypeError('callback must be a function');
    }

    this.ready.then(() => this.getFromActiveShards(cb)).catch(cb);
  }

  getFromActiveShards(cb) {
    if (this.activeTotalWeight === 0) {
      cb(null, null, false);
      return;
    }

    const slot = this.getRandomSlot();
    const list = this.activeLookup.getList(slot);
    list.get((err, payload, itemFound) => {
      if (err) {
        cb(err);
        return;
      }

      const found = itemFound === undefined ? payload !== null : itemFound;

      if (!found) {
        list.getSize((sizeErr) => {
          if (sizeErr) {
            cb(sizeErr);
            return;
          }

          if (this.getSize() === 0) {
            cb(null, null, false);
            return;
          }
          this.getFromActiveShards(cb);
        });
        return;
      }

      cb(err, payload, true);
    });
  }

  /**
   *
   * @param {number} shard
   * @returns {{listName: string, sizeChannel: string, maxListSize: (number|*)}}
   */
  generateListConfig(shard) {
    return {
      listName: `${this.config.baseKey}:l:listName::${shard}`,
      sizeChannel: `${this.config.baseKey}:channelSize:${shard}`,
      versionName: `${this.config.baseKey}:version:${shard}`,
      maxListSize: this.maxShardSize,
    };
  }

  /**
   * setup
   * @param {object} redisConfig
   */
  setupLists(redisConfig) {
    for (let i = 0; i < this.shardsLength; i += 1) {
      const dataList = new DataList(redisConfig, this.generateListConfig(i));
      dataList.on('size_change', (size) => {
        this.updateShardSize(i, size);
      });
      this.shards.push(dataList);
    }
  }

  updateShardSize(shard, size) {
    const previousSize = this.shardSizes[shard];
    this.shardSizes[shard] = size;
    this.totalSize += size - previousSize;

    if ((previousSize === 0) !== (size === 0)) {
      this.rebuildActiveLookup();
    }
    this.emit('size_change', this.totalSize);
  }

  rebuildActiveLookup() {
    const activeLookup = new Slots();
    let location = 0;

    this.shardSizes.forEach((size, shard) => {
      const weight = this.normalizedWeights[shard];

      if (size > 0 && weight > 0) {
        activeLookup.addSlots(location, location + weight, this.shards[shard]);
        location += weight;
      }
    });

    this.activeLookup = activeLookup;
    this.activeTotalWeight = location;
  }

  /**
   * setup
   * @param {number} shards
   */
  generateWeightsShards(shards) {
    let max = 0;
    let total = 0;
    const normalizedShards = [];

    shards.forEach((shard) => {
      if (typeof shard !== 'number' || !Number.isFinite(shard) || shard < 0) {
        throw new TypeError('weights must contain finite non-negative numbers');
      }

      if (shard > max) {
        max = shard;
      }
    });

    if (max === 0) {
      throw new TypeError('at least one weight must be greater than zero');
    }

    shards.forEach((shard) => {
      const weight = shard === 0 ? 0 : Math.max(1, Math.floor((shard / max) * 100));
      total += weight;
      normalizedShards.push(weight);
    });

    this.normalizedWeights = normalizedShards;
    this.totalWeight = total;
  }

  close() {
    return Promise.all(this.shards.map((shard) => shard.close()));
  }
}

module.exports = DistributedWeightedQueueing;
