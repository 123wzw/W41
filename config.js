module.exports = {
  redis: {
    host: process.env.REDIS_HOST || '127.0.0.1',
    port: process.env.REDIS_PORT || 6379,
    password: process.env.REDIS_PASSWORD || null,
    db: process.env.REDIS_DB || 0
  },
  server: {
    port: process.env.PORT || 3000
  },
  lock: {
    ttl: 30000,
    keyPrefix: 'lock:task:',
    watchdogInterval: 10000
  },
  task: {
    keyPrefix: 'task:',
    listKey: 'task:list',
    priorityQueues: {
      P0: 'task:queue:p0',
      P1: 'task:queue:p1',
      P2: 'task:queue:p2'
    },
    priorities: ['P0', 'P1', 'P2'],
    defaultPriority: 'P1',
    status: {
      PENDING: 'pending',
      RUNNING: 'running',
      COMPLETED: 'completed',
      FAILED: 'failed'
    }
  }
};
