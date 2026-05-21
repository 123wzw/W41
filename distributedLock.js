const config = require('./config');
const redisClient = require('./redisClient');

const EXTEND_LOCK_SCRIPT = `
  if redis.call('GET', KEYS[1]) == ARGV[1] then
    return redis.call('PEXPIRE', KEYS[1], ARGV[2])
  else
    return -1
  end
`;

const RELEASE_LOCK_SCRIPT = `
  if redis.call('GET', KEYS[1]) == ARGV[1] then
    return redis.call('DEL', KEYS[1])
  else
    return 0
  end
`;

class DistributedLock {
  constructor() {
    this.redis = redisClient.getClient();
    this.keyPrefix = config.lock.keyPrefix;
    this.ttl = config.lock.ttl;
    this.watchdogInterval = config.lock.watchdogInterval || 10000;
    this._watchdogs = new Map();
  }

  _getLockKey(taskId) {
    return `${this.keyPrefix}${taskId}`;
  }

  async acquire(taskId, ownerId, ttl = this.ttl) {
    const lockKey = this._getLockKey(taskId);
    const result = await this.redis.set(
      lockKey,
      ownerId,
      'NX',
      'PX',
      ttl
    );

    if (result === 'OK') {
      console.log(`[锁] 任务 ${taskId} 获取锁成功，持有者: ${ownerId}, TTL: ${ttl}ms`);
      return { success: true, lockKey, ownerId, ttl };
    }

    const currentOwner = await this.redis.get(lockKey);
    const currentTTL = await this.redis.pttl(lockKey);
    console.log(`[锁] 任务 ${taskId} 获取锁失败，当前持有者: ${currentOwner}, 剩余TTL: ${currentTTL}ms`);
    return { success: false, lockKey, currentOwner, currentTTL };
  }

  async release(taskId, ownerId) {
    const lockKey = this._getLockKey(taskId);

    this._stopWatchdog(taskId);

    try {
      const result = await this.redis.eval(RELEASE_LOCK_SCRIPT, 1, lockKey, ownerId);

      if (result === 1) {
        console.log(`[锁] 任务 ${taskId} 释放锁成功，持有者: ${ownerId}`);
        return true;
      }

      const currentOwner = await this.redis.get(lockKey);
      console.log(`[锁] 任务 ${taskId} 释放锁失败，当前持有者不匹配: ${currentOwner} !== ${ownerId}`);
      return false;
    } catch (error) {
      console.error(`[锁] 任务 ${taskId} 释放锁执行脚本失败:`, error);
      return false;
    }
  }

  async isLocked(taskId) {
    const lockKey = this._getLockKey(taskId);
    const exists = await this.redis.exists(lockKey);
    return exists === 1;
  }

  async getLockOwner(taskId) {
    const lockKey = this._getLockKey(taskId);
    return await this.redis.get(lockKey);
  }

  async getLockTTL(taskId) {
    const lockKey = this._getLockKey(taskId);
    return await this.redis.pttl(lockKey);
  }

  async extendLock(taskId, ownerId, ttl = this.ttl) {
    const lockKey = this._getLockKey(taskId);

    try {
      const result = await this.redis.eval(EXTEND_LOCK_SCRIPT, 1, lockKey, ownerId, String(ttl));

      if (result === 1) {
        console.log(`[锁][续期] 任务 ${taskId} 续期成功，新 TTL: ${ttl}ms，持有者: ${ownerId}`);
        return { success: true, ttl };
      }

      const currentOwner = await this.redis.get(lockKey);
      if (result === -1) {
        console.log(`[锁][续期] 任务 ${taskId} 续期失败，锁已不属于当前持有者: ${ownerId}, 当前持有者: ${currentOwner}`);
        return { success: false, reason: 'owner_mismatch', currentOwner };
      }

      console.log(`[锁][续期] 任务 ${taskId} 续期失败，锁可能已过期，当前持有者: ${currentOwner}`);
      return { success: false, reason: 'lock_expired', currentOwner };
    } catch (error) {
      console.error(`[锁][续期] 任务 ${taskId} 续期执行脚本失败:`, error);
      return { success: false, reason: 'error', error: error.message };
    }
  }

  startWatchdog(taskId, ownerId, onExpired, ttl = this.ttl) {
    this._stopWatchdog(taskId);

    const interval = Math.floor(ttl / 3);
    console.log(`[锁][看门狗] 任务 ${taskId} 启动看门狗，续期间隔: ${interval}ms`);

    const watchdog = setInterval(async () => {
      try {
        const result = await this.extendLock(taskId, ownerId, ttl);

        if (!result.success) {
          console.log(`[锁][看门狗] 任务 ${taskId} 续期失败，停止看门狗: ${result.reason}`);
          this._stopWatchdog(taskId);
          if (onExpired) {
            onExpired(result);
          }
        }
      } catch (error) {
        console.error(`[锁][看门狗] 任务 ${taskId} 续期异常:`, error);
      }
    }, interval);

    this._watchdogs.set(taskId, watchdog);
  }

  _stopWatchdog(taskId) {
    const watchdog = this._watchdogs.get(taskId);
    if (watchdog) {
      clearInterval(watchdog);
      this._watchdogs.delete(taskId);
      console.log(`[锁][看门狗] 任务 ${taskId} 停止看门狗`);
    }
  }

  stopAllWatchdogs() {
    for (const taskId of this._watchdogs.keys()) {
      this._stopWatchdog(taskId);
    }
  }
}

module.exports = new DistributedLock();
