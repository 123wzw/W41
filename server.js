const express = require('express');
const cors = require('cors');
const path = require('path');
const config = require('./config');
const taskManager = require('./taskManager');

const app = express();
const PORT = config.server.port;

app.use(cors());
app.use(express.json());
app.use(express.static(path.join(__dirname, 'public')));

app.post('/api/tasks', async (req, res) => {
  try {
    const { name, type, params, id, priority } = req.body;

    if (id) {
      const existingTask = await taskManager.getTask(id);
      if (existingTask && existingTask.status === 'running') {
        return res.status(409).json({
          success: false,
          message: '任务已在运行中',
          task: existingTask
        });
      }
    }

    const task = await taskManager.createTask({ name, type, params, id, priority });
    res.json({ success: true, task });
  } catch (error) {
    console.error('[API] 创建任务失败:', error);
    res.status(500).json({ success: false, error: error.message });
  }
});

app.get('/api/tasks', async (req, res) => {
  try {
    const limit = parseInt(req.query.limit) || 50;
    const tasks = await taskManager.listTasks(limit);
    res.json({ success: true, tasks });
  } catch (error) {
    console.error('[API] 获取任务列表失败:', error);
    res.status(500).json({ success: false, error: error.message });
  }
});

app.get('/api/tasks/:id', async (req, res) => {
  try {
    const task = await taskManager.getTask(req.params.id);
    if (!task) {
      return res.status(404).json({ success: false, error: '任务不存在' });
    }

    const lockInfo = await taskManager.getTaskLockInfo(req.params.id);
    res.json({ success: true, task: { ...task, lock: lockInfo } });
  } catch (error) {
    console.error('[API] 获取任务详情失败:', error);
    res.status(500).json({ success: false, error: error.message });
  }
});

app.post('/api/tasks/:id/start', async (req, res) => {
  try {
    const { workerId } = req.body;
    const result = await taskManager.startTask(req.params.id, workerId || 'api-caller');

    if (!result.success) {
      return res.status(409).json(result);
    }

    res.json(result);
  } catch (error) {
    console.error('[API] 启动任务失败:', error);
    res.status(500).json({ success: false, error: error.message });
  }
});

app.post('/api/tasks/:id/complete', async (req, res) => {
  try {
    const { workerId, result } = req.body;
    await taskManager.completeTask(req.params.id, workerId || 'api-caller', result);
    res.json({ success: true });
  } catch (error) {
    console.error('[API] 完成任务失败:', error);
    res.status(500).json({ success: false, error: error.message });
  }
});

app.post('/api/tasks/:id/fail', async (req, res) => {
  try {
    const { workerId, error } = req.body;
    await taskManager.failTask(req.params.id, workerId || 'api-caller', error);
    res.json({ success: true });
  } catch (error) {
    console.error('[API] 标记任务失败失败:', error);
    res.status(500).json({ success: false, error: error.message });
  }
});

app.get('/api/queues/stats', async (req, res) => {
  try {
    const stats = await taskManager.getQueueStats();
    res.json({ success: true, stats });
  } catch (error) {
    console.error('[API] 获取队列统计失败:', error);
    res.status(500).json({ success: false, error: error.message });
  }
});

app.get('/api/health', (req, res) => {
  res.json({ success: true, status: 'ok', timestamp: Date.now() });
});

app.listen(PORT, () => {
  console.log(`[服务器] 运行在 http://localhost:${PORT}`);
});
