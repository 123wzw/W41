const Redis = require('ioredis');
const config = require('./config');

class RedisClient {
  constructor() {
    this.client = new Redis({
      host: config.redis.host,
      port: config.redis.port,
      password: config.redis.password,
      db: config.redis.db,
      retryDelayOnFailover: 100,
      enableReadyCheck: true,
      maxRetriesPerRequest: 3
    });

    this.client.on('connect', () => {
      console.log('[Redis] 连接成功');
    });

    this.client.on('error', (err) => {
      console.error('[Redis] 连接错误:', err.message);
    });

    this.client.on('close', () => {
      console.log('[Redis] 连接关闭');
    });
  }

  getClient() {
    return this.client;
  }

  async quit() {
    await this.client.quit();
  }
}

module.exports = new RedisClient();
