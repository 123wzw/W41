const distributedLock = require('./distributedLock');

async function testLockRenewal() {
  console.log('=== 测试锁续期机制 ===\n');

  const taskId = 'test-renewal-' + Date.now();
  const ownerId = 'test-worker-001';
  const shortTTL = 5000;

  console.log(`1. 获取锁，TTL: ${shortTTL}ms`);
  const acquireResult = await distributedLock.acquire(taskId, ownerId, shortTTL);
  console.log('   结果:', acquireResult.success ? '成功' : '失败');

  if (!acquireResult.success) {
    console.log('   获取锁失败，测试终止');
    process.exit(1);
  }

  const ttl1 = await distributedLock.getLockTTL(taskId);
  console.log(`   初始 TTL: ${ttl1}ms\n`);

  console.log('2. 启动看门狗自动续期...');
  let renewalCount = 0;
  distributedLock.startWatchdog(
    taskId,
    ownerId,
    (result) => {
      console.log(`   ❌ 锁过期回调被触发，这不该发生! 原因: ${result.reason}`);
    },
    shortTTL
  );

  console.log('3. 等待 7 秒（超过初始 TTL 2 秒），观察锁是否被续期...\n');

  let checkCount = 0;
  const checkInterval = setInterval(async () => {
    checkCount++;
    const ttl = await distributedLock.getLockTTL(taskId);
    const owner = await distributedLock.getLockOwner(taskId);
    renewalCount++;
    console.log(`   [${checkCount * 2}s] TTL: ${ttl}ms, 持有者: ${owner}`);

    if (ttl < 0) {
      console.log('\n   ❌ 锁已过期！续期机制失效');
      clearInterval(checkInterval);
      await cleanup();
      process.exit(1);
    }

    if (checkCount >= 4) {
      clearInterval(checkInterval);
      console.log('\n   ✅ 锁续期机制正常工作！');
      await testWrongOwnerRenewal(taskId, ownerId);
    }
  }, 2000);
}

async function testWrongOwnerRenewal(taskId, correctOwner) {
  console.log('\n=== 测试非持有者无法续期 ===\n');

  const wrongOwner = 'malicious-worker';
  console.log(`1. 正确持有者: ${correctOwner}`);
  console.log(`2. 尝试用错误持有者 ${wrongOwner} 续期...`);

  const result = await distributedLock.extendLock(taskId, wrongOwner, 10000);
  console.log(`   续期结果: ${result.success ? '成功' : '失败'}`);
  console.log(`   原因: ${result.reason}`);

  if (result.success) {
    console.log('   ❌ 错误！非持有者应该无法续期');
    await cleanup();
    process.exit(1);
  } else {
    console.log('   ✅ 正确！非持有者无法续期\n');
  }

  const currentOwner = await distributedLock.getLockOwner(taskId);
  console.log(`3. 当前锁持有者: ${currentOwner}`);
  console.log(`   ${currentOwner === correctOwner ? '✅ 持有者正确' : '❌ 持有者错误'}`);

  await testLockRelease(taskId, correctOwner);
}

async function testLockRelease(taskId, ownerId) {
  console.log('\n=== 测试释放锁 ===\n');

  console.log('1. 停止看门狗');
  distributedLock.stopAllWatchdogs();

  console.log('2. 释放锁...');
  const releaseResult = await distributedLock.release(taskId, ownerId);
  console.log(`   结果: ${releaseResult ? '成功' : '失败'}`);

  const isLocked = await distributedLock.isLocked(taskId);
  console.log(`3. 锁是否存在: ${isLocked ? '是' : '否'}`);

  if (isLocked) {
    console.log('   ❌ 锁未被正确释放');
    await cleanup();
    process.exit(1);
  } else {
    console.log('   ✅ 锁已正确释放');
  }

  console.log('\n=== 所有测试通过！===');
  await cleanup();
  process.exit(0);
}

async function cleanup() {
  distributedLock.stopAllWatchdogs();
  const redisClient = require('./redisClient');
  await redisClient.quit();
}

process.on('SIGINT', async () => {
  console.log('\n收到中断信号，清理中...');
  await cleanup();
  process.exit(0);
});

testLockRenewal().catch(async (error) => {
  console.error('测试出错:', error);
  await cleanup();
  process.exit(1);
});
