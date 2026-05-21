const { v4: uuidv4 } = require('uuid');
const config = require('./config');
const redisClient = require('./redisClient');
const distributedLock = require('./distributedLock');

class TaskManager {
  constructor() {
    this.redis = redisClient.getClient();
    this.keyPrefix = config.task.keyPrefix;
    this.listKey = config.task.listKey;
    this.priorityQueues = config.task.priorityQueues;
    this.priorities = config.task.priorities;
    this.defaultPriority = config.task.defaultPriority;
    this.status = config.task.status;
  }

  _getTaskKey(taskId) {
    return `${this.keyPrefix}${taskId}`;
  }

  _getPriorityQueueKey(priority) {
    const validPriority = this.priorities.includes(priority) ? priority : this.defaultPriority;
    return this.priorityQueues[validPriority];
  }

  _normalizePriority(priority) {
    if (!priority) return this.defaultPriority;
    const upperPriority = String(priority).toUpperCase();
    return this.priorities.includes(upperPriority) ? upperPriority : this.defaultPriority;
  }

  async createTask(taskData) {
    const taskId = taskData.id || uuidv4();
    const priority = this._normalizePriority(taskData.priority);

    const task = {
      id: taskId,
      name: taskData.name || '数据清洗任务',
      type: taskData.type || 'data_cleaning',
      priority,
      params: taskData.params || {},
      status: this.status.PENDING,
      createdAt: Date.now(),
      startedAt: null,
      completedAt: null,
      workerId: null,
      result: null,
      error: null
    };

    await this.redis.set(this._getTaskKey(taskId), JSON.stringify(task));
    await this.redis.lpush(this.listKey, taskId);

    const queueKey = this._getPriorityQueueKey(priority);
    await this.redis.lpush(queueKey, taskId);

    console.log(`[任务] 创建任务 ${taskId}: ${task.name}, 优先级: ${priority}, 队列: ${queueKey}`);
    return task;
  }

  async getTask(taskId) {
    const taskStr = await this.redis.get(this._getTaskKey(taskId));
    if (!taskStr) return null;
    return JSON.parse(taskStr);
  }

  async updateTask(taskId, updates) {
    const task = await this.getTask(taskId);
    if (!task) return null;

    const updatedTask = { ...task, ...updates };
    await this.redis.set(this._getTaskKey(taskId), JSON.stringify(updatedTask));
    return updatedTask;
  }

  async listTasks(limit = 50) {
    const taskIds = await this.redis.lrange(this.listKey, 0, limit - 1);
    const tasks = [];

    for (const taskId of taskIds) {
      const task = await this.getTask(taskId);
      if (task) {
        const lockInfo = await this.getTaskLockInfo(taskId);
        tasks.push({ ...task, lock: lockInfo });
      }
    }

    return tasks;
  }

  async getTaskLockInfo(taskId) {
    const isLocked = await distributedLock.isLocked(taskId);
    if (!isLocked) return { locked: false };

    const owner = await distributedLock.getLockOwner(taskId);
    const ttl = await distributedLock.getLockTTL(taskId);

    return {
      locked: true,
      owner,
      ttl,
      expiresAt: Date.now() + ttl
    };
  }

  async startTask(taskId, workerId) {
    const lockResult = await distributedLock.acquire(taskId, workerId);

    if (!lockResult.success) {
      return {
        success: false,
        message: '任务已在运行中',
        currentOwner: lockResult.currentOwner
      };
    }

    const task = await this.updateTask(taskId, {
      status: this.status.RUNNING,
      startedAt: Date.now(),
      workerId
    });

    console.log(`[任务] 任务 ${taskId} 开始执行，Worker: ${workerId}`);
    return { success: true, task };
  }

  async completeTask(taskId, workerId, result) {
    await this.updateTask(taskId, {
      status: this.status.COMPLETED,
      completedAt: Date.now(),
      result
    });

    console.log(`[任务] 任务 ${taskId} 执行完成`);
    return true;
  }

  async failTask(taskId, workerId, error) {
    await this.updateTask(taskId, {
      status: this.status.FAILED,
      completedAt: Date.now(),
      error: error.message || String(error)
    });

    console.log(`[任务] 任务 ${taskId} 执行失败: ${error}`);
    return true;
  }

  async getPendingTasks() {
    const tasks = await this.listTasks(100);
    return tasks.filter(t => t.status === this.status.PENDING);
  }

  async popNextTaskFromPriorityQueue(timeout = 0) {
    const queueKeys = this.priorities.map(p => this.priorityQueues[p]);

    console.log(`[任务队列] 按优先级尝试弹出任务，队列顺序: ${queueKeys.join(' -> ')}`);

    const result = await this.redis.brpop(...queueKeys, timeout);

    if (!result) {
      return null;
    }

    const [queueKey, taskId] = result;
    const task = await this.getTask(taskId);

    if (!task) {
      console.log(`[任务队列] 从队列 ${queueKey} 弹出任务 ${taskId}，但任务不存在`);
      return null;
    }

    if (task.status !== this.status.PENDING) {
      console.log(`[任务队列] 从队列 ${queueKey} 弹出任务 ${taskId}，但任务状态为 ${task.status}，跳过`);
      return null;
    }

    const priority = this.priorities.find(p => this.priorityQueues[p] === queueKey) || this.defaultPriority;
    console.log(`[任务队列] 从 ${queueKey} 队列弹出任务 ${taskId} (优先级: ${priority})`);

    return { task, priority, queueKey };
  }

  async getQueueStats() {
    const stats = {};
    for (const priority of this.priorities) {
      const queueKey = this.priorityQueues[priority];
      const length = await this.redis.llen(queueKey);
      stats[priority] = {
        queueKey,
        length
      };
    }
    return stats;
  }

  async clearAllQueues() {
    const queueKeys = Object.values(this.priorityQueues);
    await this.redis.del(...queueKeys);
    console.log('[任务队列] 已清空所有优先级队列');
  }
}

module.exports = new TaskManager();
