---
title: 缓存一致性、singleflight 与限流容灾
description: CloudTask 读链路核心复盘：基于 SET NX + Lua 防并发旧值回填、singleflight 请求取消隔离、令牌桶与信号量回源保护，以及 k6 与 PostgreSQL 实证数据
---

# 缓存一致性、singleflight 与限流容灾

> [!NOTE]
> 本文为 [CloudTask Go](https://github.com/Im-Sage/cloudtask-go) 项目复盘第 1 篇，聚焦单任务查询 `GET /tasks/:id` 背后的核心工程问题：**高并发下既要保住低延迟吞吐，又不能因为并发读写、客户端断开、冷 Key 击穿或恶意穿透把 PostgreSQL 打垮，更不能让旧数据污染共享缓存。**

## 1. 整体读链路与多层防线设计

CloudTask 使用 Go + Gin + Redis + PostgreSQL 构建，缓存 key 格式为 `cloudtask:task:<id>:v2`。一次单任务查询 `GetTaskByID` 按顺序经过五道防线：

![GetTaskByID 高并发读链路与多级防线](/images/cache-read-flow.svg)

1. **一次查询 Redis（`100ms` 超时）**：调用 `TaskCache.GetResult`，命中真实任务直接返回 `200`，命中空值标记（`{"exists":false}`）直接返回 `404`。若读到 `loading:` 前缀，说明有请求正在回源查库，按**未命中**处理，避免把临时占位令牌当成业务数据或 404。
2. **进程内合并回源（`singleflight.DoChan`）**：以 `"task:<id>"` 为 key 合并同一 Pod 内的并发未命中请求，并基于 `context.WithoutCancel(ctx)` 创建独立 `3s` 超时的 `loadCtx`。
3. **回调内二次查缓存（`100ms` 超时）**：避免前一个刚释放的回源请求已经填好缓存，自己还要多余走一遍限流与查库。
4. **回源令牌桶限流 + 并发信号量**：
   - `limiter`（`rate.NewLimiter(rate.Limit(10), 5)`）：每秒补充 10 个令牌、突发容量 5，取不到直接快速失败返回 `429 RATE_LIMITED`；
   - `slots`（`make(chan struct{}, 10)`）：限制同时真正执行查库与回填的并发槽位数，防止慢查询堆积打满数据库连接池。
5. **令牌占位查库与条件回填**：先用 `BeginFill` 抢占回填资格，查 PostgreSQL 后再通过 `FinishFill` 的 Lua 脚本原子校验并写入（任务或空值均使用 `10s + [0, 60s)` 随机抖动 TTL，错峰防雪崩）。

### 为什么把 `singleflight` 放在限流之前？

如果把 `limiter` 放在最外层（查缓存之前），热缓存命中也会消耗令牌并被误限流(也就是误杀)；如果放在 `singleflight` 之前，100 个同时打向同一个冷 Key 的请求还没来得及合并，就会先各自去抢令牌和并发槽位，直接触发大量本可避免的 `429`。

把 `limiter` 和 `slots` 放在 `singleflight` 回调内部、二次查缓存之后，**100 个同 Key 并发未命中合并后只会消耗 1 个令牌和 1 个槽位**，限流器只需要承受“不同冷 Key 的真实回源速率”。

---

## 2. 缓存一致性：用 `SET NX` 令牌 + Lua 终结并发旧值回填

### 2.1 为什么不用“延迟双删”？

经典的 Cache-Aside（先更新数据库，再删除缓存）仍有一个经典并发窗口：

1. 请求 A 读缓存未命中，去 PostgreSQL 查到旧标题 `"待审核"`，暂存在内存里（还未写回 Redis）；
2. 请求 B 更新 PostgreSQL 为 `"已审核"` 并提交事务，随即对 Redis 执行 `DEL K`（删了一个本来就不存在的 key）；
3. 请求 A 恢复执行，用普通 `SET K` 把手里的 `"待审核"` 写回 Redis，造成较长时间的脏读。

很多人用“延迟双删”（写库删缓存后 `sleep` 一段时间再删一次）缓解这个问题，但 **延迟时间只能拍脑袋**：`sleep` 太短，依然兜不住慢查询的 A；`sleep` 太长，要么拖慢写接口响应，要么需要额外引入异步延迟任务。

### 2.2 `BeginFill` + `FinishFill` 的原子设计

与其赌“等待时间窗口”，不如直接由 Redis 在写入瞬间做权限校验：

![防并发旧值回填时序](/images/cache-backfill-race.svg)

核心代码位于 `internal/cache/task_cache.go`：

```go
// BeginFill 在查数据库前尝试领取回填令牌。返回空串表示本次只查库。
func (c *TaskCache) BeginFill(ctx context.Context, id int64) (string, error) {
	redisCtx, cancel := context.WithTimeout(ctx, 100*time.Millisecond)
	defer cancel()

	token := "loading:" + uuid.NewString()
	key := taskKey2(id)
	ok, err := c.client.SetNX(redisCtx, key, token, 3*time.Second).Result()
	if err != nil || !ok {
		return "", err
	}
	return token, nil
}

var fillIfOwner = redis.NewScript(`
    if redis.call("GET", KEYS[1]) ~= ARGV[1] then
        return 0
    end
    redis.call("SET", KEYS[1], ARGV[2], "PX", ARGV[3])
    return 1
`)
```

这套方案成立依赖三个关键细节：

1. **必须先领令牌，再查数据库**：如果先查库再领令牌，B 删完缓存时 Redis 为空，A 照样能领到新令牌把旧值写回去；只有查库前占住 key，B 提交后执行的 `DEL` 才能精准撤销 A 的回填资格。
2. **比较与写入必须放进同一段 Lua**：如果拆成 Go 里的 `GET` + `SET` 两条命令，B 的 `DEL` 依然可以插在中间；Lua 脚本在 Redis 单线程内原子执行，彻底消除判断后写入的竞态。
3. **新建任务也要删缓存**：如果 A 先查一个不存在的 ID 得到 `ErrTaskNotFound`，同时 B 创建了该 ID 并提交，A 后续尝试回填空值标记 `{"exists":false}` 时，也会被 `CreateTask` 的 `DeleteTask` 拦截，避免刚创建的任务马上被读成 404。

### 2.3 写路径里的两个细节与兜底边界

- **为什么写操作删缓存也用了 `context.WithoutCancel(ctx)`？**
  在 `UpdateTask`、`CreateTask`、`DeleteTask` 等写路径中，PostgreSQL 事务已经提交成功，此时如果客户端刚好超时断开导致原始 `ctx` 被取消，直接用原 `ctx` 调 Redis `DEL` 会立刻失败并留下旧缓存。使用 `context.WithTimeout(context.WithoutCancel(ctx), 100*time.Millisecond)`，可以保证数据库一旦提交，删缓存动作不会受客户端断连牵连，仍尽力在 100ms 窗口内完成失效。
- **如果 Redis `DEL` 本身失败了怎么办？**
  当前实现会在 `DEL` 失败时记录告警日志，不阻断已提交的写请求；同时所有缓存均带有 `10s ~ 70s` 的短随机 TTL，限制了极端情况下的脏数据存活上限。若后续需要更强的一致性或拉长缓存 TTL，演进方案是在写库同一事务中落一张**本地失效事件表**（或借助消息队列 / PG WAL 订阅）做异步补删重试。

---

## 3. `singleflight` 请求取消隔离与 Redis 降级

### 3.1 `Do` 的连坐坑与 `DoChan` + `WithoutCancel` 解法

如果直接使用 `singleflight.Do(key, fn)` 并把首个请求 A 的 `ctx` 传给数据库查询，一旦 A 在查询途中主动断开，数据库驱动收到 `context.Canceled` 后直接报错，**同一批共享结果的 B、C 也会被连坐失败**；反过来如果 B 自己超时了，同步阻塞在 `Do` 上也无法及时脱身。

`GetTaskByID` 的做法是改用 `DoChan`：

```go
resultCh := s.loadGroup.DoChan(key, func() (interface{}, error) {
	// 共享回源使用独立的 3s 生命周期，不随首个请求 A 取消而中断
	loadCtx, cancel := context.WithTimeout(
		context.WithoutCancel(ctx),
		3*time.Second,
	)
	defer cancel()
	// ... 二次查缓存 -> limiter -> slots -> BeginFill -> 查库 -> FinishFill
})

select {
case <-ctx.Done():
	return model.Task{}, ctx.Err()
case result := <-resultCh:
	if err := ctx.Err(); err != nil {
		return model.Task{}, err
	}
	if result.Err != nil {
		return model.Task{}, result.Err
	}
	// ...
}
```

这里有两个工程取舍需要心里有数：
- `WithoutCancel(ctx)` 保留了 context 中的链路元数据，同时剥离取消信号并重设 `3s` 总预算，由 `slots` 和 `3s` 超时兜底防止后台慢查询失控。
- 即使 A、B、C 全部在中途提前断开，后台这次回源仍会跑完（或在 `3s` 时超时退出），顺便把缓存预热好。
- 仓库中的 `TestSingleflightCancellationIsolation`（位于 `internal/service/singleflight_cancellation_test.go`）连续执行 100 次通过：取消先发起的 A 后，A 立刻返回 `context.Canceled`，而 B、C 正常拿到同一份结果且仓储回源计数始终为 `1`。

### 3.2 Redis 故障时的降级策略

当 Redis 失联或单次操作超过 `100ms` 时，一次查询、二次查询、`BeginFill`、`FinishFill` 均不会让接口直接 500：服务打印 Warn 日志后**退化为受限流保护的直连查库路径**。有 `singleflight`、`limiter` 和 `slots` 顶在前面，PostgreSQL 依然不会因缓存短暂不可用而雪崩。

---

## 4. `k6` 压测与 PostgreSQL 实证数据

2026-12-12 在本机 Docker Compose 单 API 实例上使用 [benchmarks/task-read.js](https://github.com/Im-Sage/cloudtask-go/blob/main/benchmarks/task-read.js) 对 `GET /tasks/:id` 进行了四组验证（`warm`、`negative` 每档跑 3 轮取中位数）：

| 压测模式 | 条件 | 吞吐 / 响应统计 | P95 | P99 | 核心结论 |
| --- | --- | --- | ---: | ---: | --- |
| 热点缓存 `warm` | 10 VUs, 5s | **9,813 QPS**（全 200） | 1.51 ms | 1.76 ms | 缓存命中路径无锁开销 |
| 热点缓存 `warm` | 50 VUs, 5s | **18,655 QPS**（全 200） | 4.26 ms | 5.78 ms | 吞吐随并发线性提升 |
| 热点缓存 `warm` | 100 VUs, 5s | **21,539 QPS**（全 200） | 7.91 ms | 10.99 ms | 零错误、零限流 |
| 空值缓存 `negative` | 100 VUs, 5s | **22,510 QPS**（全 404） | 7.51 ms | 10.02 ms | 固定不存在 ID 被空值缓存完全接住 |

接下来两组实验直接验证**缓存未命中后，到底有多少流量真正打到了 PostgreSQL**：

1. **同一冷 Key 并发击穿（`cold`, 100 VUs 各读 1 次）**
   - 清理目标 Key 后发起 100 并发请求：**100/100 全部返回 `200`**，`status_429 = 0`。
   - 压测前后查询 `pg_stat_user_tables`（`relname = 'tasks'`）：`idx_scan` 从 `31` 增至 `32`（**`+1`**），`idx_tup_fetch` 从 `20` 增至 `21`（**`+1`**），`seq_scan` 始终为 `0`。
   - 实锤：**100 并发下数据库只执行了 1 次主键索引扫描并取回 1 行数据**。

2. **随机冷 ID 穿透（`limit`, 持续 10s, `START_ID + iterationInTest`）**

| 到达速率 (`RATE`) | 总请求数 | 放行查库 (`404`) | 限流拦截 (`429`) | 平均耗时 (`avg`) | P99 |
| ---: | ---: | ---: | ---: | ---: | ---: |
| `5 /s`（低于阈值） | 50 | **50** (100%) | **0** (0%) | 3.26 ms | 9.98 ms |
| `20 /s`（2×阈值） | 201 | **104** (51.7%) | **97** (48.3%) | 3.17 ms | 8.89 ms |
| `50 /s`（5×阈值） | 501 | **104** (20.8%) | **397** (79.2%) | **1.84 ms** | 7.62 ms |

- **为什么是 `104` 次？** 单实例桶容量 `burst = 5`、补充速率 `10/s`（每 `100ms` 补 1 个）。以 `RATE=50/s`（请求间隔 `20ms`）为例，500 个请求跨度为 `499 × 20ms = 9980ms`，其间新生成 `⌊9980 / 100⌋ = 99` 个令牌，加上初始 5 个令牌恰好放行 `5 + 99 = 104` 次。
- **Fail-fast 保护效果**：压力从 `20/s` 暴涨到 `50/s` 时，落库次数严格锁定在 `104`，多出的 300 个穿透请求 100% 被内存限流器拦截为 `429`，平均耗时反而从 `3.26ms` 降到 `1.84ms`。

---

## 5. 架构局限与多副本演进思路

上述机制在单实例上严丝合缝，但在部署到 Kubernetes 3 副本后，必须清醒认识它们的边界：

1. **进程内保护会随副本数线性放大**：`singleflight`、`limiter` 和 `slots` 都驻留在各自 Pod 内存中。3 个副本下，总回源放行上限会变成 `30/s`（突发 `15`），同一冷 ID 最多也可能有 3 个 Pod 各自查一次库（好在跨 Pod 有 `BeginFill` 抢占，只有一个 Pod 会写入共享 Redis）。如果后续接入 HPA 自动扩到几十个副本，本地限流会失去对后端单实例 PG 的绝对保护，需要演进为 **Redis Lua 全局令牌桶/滑动窗口**（同时保留本地限流作为 Redis 故障时的降级兜底）。
2. **删缓存失败的最终一致性补偿**：当前依靠告警 + `10s~70s` 短 TTL 控制脏窗口；如果业务要求缓存长期有效且不允许短时脏读，需要通过 **本地消息表（与业务更新同事务落库）或订阅 PostgreSQL WAL（CDC）** 异步重试删缓存。
3. **海量随机不存在 ID 穿透**：目前因为多副本本地 Bloom 同步问题已主动下线本地过滤器（详见第 2 篇复盘），若未来面对远超空值缓存承载力的恶意扫描，应引入 **RedisBloom / 集中式 Bitmap** 或在网关层做规则校验。
