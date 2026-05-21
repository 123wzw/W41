const { v4: uuidv4 } = require('uuid');
const taskManager = require('./taskManager');
const distributedLock = require('./distributedLock');
const config = require('./config');

class TaskInterruptedError extends Error {
  constructor(message) {
    super(message);
    this.name = 'TaskInterruptedError';
  }
}

class Worker {
  constructor() {
    this.workerId = process.env.WORKER_ID || `worker-${uuidv4().slice(0, 8)}`;
    this.isRunning = false;
    this.currentTask = null;
    this._taskAbortController = null;
    this._isTaskInterrupted = false;
    this._isWaitingForTask = false;
  }

  async start() {
    this.isRunning = true;
    console.log(`[Worker] ${this.workerId} 启动成功，使用优先级队列模式`);
    console.log(`[Worker] 优先级顺序: ${config.task.priorities.join(' -> ')}`);
    this._taskLoop();
  }

  async stop() {
    this.isRunning = false;
    if (this._taskAbortController) {
      this._taskAbortController.abort();
    }
    distributedLock.stopAllWatchdogs();
    console.log(`[Worker] ${this.workerId} 已停止`);
  }

  async _taskLoop() {
    while (this.isRunning) {
      try {
        if (!this.currentTask) {
          await this._tryAcquireTask();
        } else {
          await this._sleep(100);
        }
      } catch (error) {
        console.error(`[Worker] ${this.workerId} 任务循环出错:`, error);
        await this._sleep(1000);
      }
    }
  }

  _sleep(ms) {
    return new Promise(resolve => setTimeout(resolve, ms));
  }

  async _tryAcquireTask() {
    this._isWaitingForTask = true;
    console.log(`[Worker] ${this.workerId} 等待任务...`);

    const queueResult = await taskManager.popNextTaskFromPriorityQueue(5);

    this._isWaitingForTask = false;

    if (!queueResult) {
      return;
    }

    const { task, priority } = queueResult;

    const startResult = await taskManager.startTask(task.id, this.workerId);

    if (startResult.success) {
      this.currentTask = startResult.task;
      this._isTaskInterrupted = false;
      this._taskAbortController = new AbortController();
      console.log(`[Worker] ${this.workerId} 获得任务: ${task.id} (优先级: ${priority})`);

      this._startWatchdog(task.id);
      await this._executeTask(startResult.task);
    } else {
      console.log(`[Worker] ${this.workerId} 尝试获取任务 ${task.id} 失败: ${startResult.message}`);
    }
  }

  _startWatchdog(taskId) {
    distributedLock.startWatchdog(
      taskId,
      this.workerId,
      (result) => this._onLockExpired(taskId, result),
      config.lock.ttl
    );
  }

  _onLockExpired(taskId, result) {
    console.error(`[Worker][锁丢失] 任务 ${taskId} 锁已丢失，原因: ${result.reason}, 当前持有者: ${result.currentOwner}`);
    console.error(`[Worker][锁丢失] 正在中断任务 ${taskId} 的执行...`);

    this._isTaskInterrupted = true;
    if (this._taskAbortController) {
      this._taskAbortController.abort();
    }

    if (this.currentTask && this.currentTask.id === taskId) {
      taskManager.failTask(
        taskId,
        this.workerId,
        new Error(`锁已丢失，任务被中断。原因: ${result.reason}, 当前持有者: ${result.currentOwner}`)
      ).catch(err => {
        console.error(`[Worker] 更新任务 ${taskId} 状态失败:`, err);
      });
      this.currentTask = null;
    }
  }

  async _executeTask(task) {
    try {
      console.log(`[Worker] ${this.workerId} 开始执行任务: ${task.id}`);
      const result = await this._simulateDataCleaning(task);

      if (this._isTaskInterrupted) {
        console.log(`[Worker] ${this.workerId} 任务 ${task.id} 已被中断，丢弃结果`);
        return;
      }

      await taskManager.completeTask(task.id, this.workerId, result);
      console.log(`[Worker] ${this.workerId} 任务完成: ${task.id}`);
    } catch (error) {
      if (error.name === 'TaskInterruptedError') {
        console.log(`[Worker] ${this.workerId} 任务 ${task.id} 被主动中断`);
      } else {
        console.error(`[Worker] ${this.workerId} 任务执行失败 ${task.id}:`, error);
        if (!this._isTaskInterrupted) {
          await taskManager.failTask(task.id, this.workerId, error);
        }
      }
    } finally {
      distributedLock.release(task.id, this.workerId);
      this.currentTask = null;
      this._taskAbortController = null;
      this._isTaskInterrupted = false;
    }
  }

  async _simulateDataCleaning(task) {
    const params = task.params || {};
    const duration = params.duration || 5000;
    const dataSize = params.dataSize || 1000;

    console.log(`[Worker] ${this.workerId} 模拟数据清洗，数据量: ${dataSize} 条，预计耗时: ${duration}ms`);

    await this._sleepInterruptible(duration);

    if (this._isTaskInterrupted) {
      throw new TaskInterruptedError('任务因锁丢失被中断');
    }

    const cleanedCount = Math.floor(dataSize * (0.85 + Math.random() * 0.1));
    const invalidCount = dataSize - cleanedCount;

    return {
      cleanedCount,
      invalidCount,
      totalCount: dataSize,
      cleanedRatio: (cleanedCount / dataSize).toFixed(4),
      duration,
      workerId: this.workerId,
      timestamp: Date.now()
    };
  }

  async _sleepInterruptible(ms) {
    return new Promise((resolve, reject) => {
      const startTime = Date.now();
      const checkInterval = 100;

      const check = () => {
        if (this._isTaskInterrupted) {
          reject(new TaskInterruptedError('睡眠被中断'));
          return;
        }

        if (Date.now() - startTime >= ms) {
          resolve();
          return;
        }

        setTimeout(check, checkInterval);
      };

      check();
    });
  }
}

const worker = new Worker();
worker.start();

process.on('SIGINT', async () => {
  console.log(`[Worker] 收到 SIGINT 信号，正在停止...`);
  await worker.stop();
  process.exit(0);
});

process.on('SIGTERM', async () => {
  console.log(`[Worker] 收到 SIGTERM 信号，正在停止...`);
  await worker.stop();
  process.exit(0);
});
