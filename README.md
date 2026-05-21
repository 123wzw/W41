# Redis 分布式锁任务调度原型

基于 Redis SETNX 机制实现的分布式任务调度系统，确保同一个任务 ID 在同一时间只能被一个 Worker 节点执行。

## 架构设计

```
┌─────────────────┐     ┌─────────────────┐     ┌─────────────────┐
│   前端管理台     │────▶│   API 服务器    │────▶│   Redis 存储    │
└─────────────────┘     └─────────────────┘     └─────────────────┘
                                                         ▲
                                                         │
                                                         ▼
                                                  ┌─────────────┐
                                                  │  Worker 节点  │
                                                  └─────────────┘
```

## 核心特性

- ✅ **分布式锁**: 使用 Redis `SET key value NX PX ttl` 原语实现原子锁
- ✅ **锁自动过期**: 锁带有 TTL，防止 Worker 崩溃导致死锁
- ✅ **看门狗自动续期**: 类似 Redisson 的看门狗机制，任务执行中自动续期锁
- ✅ **原子锁操作**: 使用 Lua 脚本保证续期和释放锁的原子性
- ✅ **锁丢失中断**: 续期失败时自动中断任务，避免并发执行
- ✅ **优先级队列**: P0-P2 三级优先级，高优先级任务优先执行
- ✅ **阻塞弹出**: 使用 BRPOP 命令，优先级从高到低阻塞弹出任务
- ✅ **多 Worker 支持**: 可启动多个 Worker 节点，任务自动负载均衡
- ✅ **任务状态追踪**: 完整的任务生命周期管理（pending → running → completed/failed）
- ✅ **可视化管理台**: 友好的 Web 界面，提交任务和查看状态

## 项目结构

```
.
├── package.json          # 项目依赖
├── config.js             # 配置文件
├── redisClient.js        # Redis 客户端封装
├── distributedLock.js    # 分布式锁核心实现（含看门狗机制）
├── taskManager.js        # 任务管理模块
├── server.js             # Express API 服务器
├── worker.js             # Worker 任务执行节点（支持锁丢失中断）
├── test-lock-renewal.js  # 锁续期机制测试脚本
├── README.md             # 项目文档
└── public/
    └── index.html        # 前端管理台页面
```

## 快速开始

### 1. 环境要求

- Node.js >= 14.x
- Redis >= 5.x

### 2. 安装依赖

```bash
npm install
```

### 3. 启动 Redis

确保 Redis 服务已启动，默认连接 `127.0.0.1:6379`

### 4. 启动服务

方式一：分别启动（推荐用于测试）

```bash
# 终端 1: 启动 API 服务器
npm start

# 终端 2: 启动 Worker 节点（可启动多个）
npm run worker

# 终端 3: 启动第二个 Worker 节点
WORKER_ID=worker-2 npm run worker
```

方式二：一键启动（开发模式）

```bash
npm run dev
```

### 5. 访问管理台

打开浏览器访问: http://localhost:3000

## 分布式锁实现原理

### 核心代码

```javascript
// distributedLock.js:15-32
async acquire(taskId, ownerId) {
  const lockKey = this._getLockKey(taskId);
  const result = await this.redis.set(
    lockKey,
    ownerId,
    'NX',    // 仅当 key 不存在时设置
    'PX',    // 设置过期时间（毫秒）
    this.ttl
  );

  if (result === 'OK') {
    return { success: true, lockKey, ownerId };
  }

  const currentOwner = await this.redis.get(lockKey);
  return { success: false, lockKey, currentOwner };
}
```

### 关键设计

| 参数 | 说明 | 作用 |
|------|------|------|
| `NX` | 仅当 key 不存在时设置 | 确保只有一个客户端能成功设置 key |
| `PX` | 设置过期时间（毫秒） | 防止 Worker 崩溃后锁永远存在 |
| `ownerId` | 锁的持有者标识 | 释放锁时验证身份，避免误删 |

## API 接口

### 提交任务

```http
POST /api/tasks
Content-Type: application/json

{
  "name": "数据清洗任务",
  "id": "daily-clean-001",
  "type": "data_cleaning",
  "params": {
    "dataSize": 10000,
    "duration": 10000
  }
}
```

### 获取任务列表

```http
GET /api/tasks?limit=50
```

### 获取任务详情

```http
GET /api/tasks/:id
```

### 手动启动任务

```http
POST /api/tasks/:id/start
Content-Type: application/json

{
  "workerId": "manual-trigger"
}
```

## 测试分布式锁

### 测试场景 1：相同任务 ID 并发提交

1. 在任务表单中设置 **任务 ID** 为 `test-lock-001`
2. 点击提交，任务开始执行
3. 在任务执行期间（5秒内），再次提交相同 ID 的任务
4. 预期结果：返回"任务已在运行中"错误

### 测试场景 2：多 Worker 竞争

```bash
# 启动多个 Worker
WORKER_ID=worker-1 npm run worker
WORKER_ID=worker-2 npm run worker
WORKER_ID=worker-3 npm run worker
```

提交多个任务，观察每个任务只会被一个 Worker 获取执行。

## 配置说明

可以通过环境变量覆盖默认配置：

```bash
# Redis 配置
REDIS_HOST=127.0.0.1
REDIS_PORT=6379
REDIS_PASSWORD=your_password
REDIS_DB=0

# 服务器配置
PORT=3000

# 锁配置
LOCK_TTL=300000  # 锁默认 TTL 5分钟

# Worker 配置
WORKER_ID=worker-1
POLL_INTERVAL=2000  # 轮询间隔 2秒
```

## Redis Key 设计

| Key 模式 | 说明 | 类型 |
|----------|------|------|
| `lock:task:{taskId}` | 任务分布式锁 | String |
| `task:{taskId}` | 任务详情 | String (JSON) |
| `task:list` | 任务 ID 列表（用于展示） | List |
| `task:queue:p0` | P0 优先级任务队列 | List |
| `task:queue:p1` | P1 优先级任务队列 | List |
| `task:queue:p2` | P2 优先级任务队列 | List |

## 注意事项

1. **锁过期时间**: 需要根据实际任务执行时长合理设置 TTL
2. **任务幂等性**: 业务逻辑需要保证幂等，防止任务重复执行
3. **Redis 高可用**: 生产环境建议使用 Redis 集群或哨兵模式
4. **锁续期**: 长任务需要实现锁续期机制，本项目已内置
