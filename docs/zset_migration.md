# 排行榜底层存储 ZSET 化迁移方案（方案 A）

> **状态**：设计待评审，未实施
> **涉及仓库**：`common/rank`（新增实现）、`socialserver`（开关与接线）、`golib`（无改动）
> **约束**：现有 `rank.Service` 接口不变；存量 Redis 数据可无损迁移；可随时开关回滚

---

## 1 · 为什么做

现状（见 [service_redis.go](../../../common/rank/service_redis.go)）：榜单成员存 `rank:mb:{id}` **HASH**，排名靠 Go 侧 `HGETALL` 全量拉回 + `sort.Slice` 实时排序：

| 操作 | 现状成本 | ZSET 化后 |
|---|---|---|
| `GetMemRank` 查单人名次 | HGETALL O(N) 网络 + O(NlogN) 排序，~3 RTT | `ZREVRANK` + `ZSCORE` O(log N)，2 RTT |
| `Range` 查前 K 名 | 同上（查前 10 也全量排序） | `ZREVRANGE 0 K-1` O(K + log N) |
| `Snapshot` 全量快照 | HGETALL + 排序 | `ZREVRANGE 0 -1`（已排序，零 CPU） |
| 机器人 tick 取榜一 | `Range(0,-1)` 全量 | `ZREVRANGE 0 0` O(1) |

成员数到万级时，查询的 CPU 与网络先于 Redis 内存成为瓶颈。本文档是实施前的完整设计。

## 2 · 排序语义的形式化（先钉死，再谈实现）

现有排序（`buildSnapshotSlice`）：

1. 主键：`Score`，方向由 `ScoreOrder`（desc/asc）决定；
2. 平分：`TieBreakPolicy` = FirstEnter → `Sequence` 小者（先进榜者）在前；
3. `Sequence` 由 `rank:seq` INCR 单调分配，全局唯一。

**ZSET 单 score 承载复合键**：`composite = score * SEQ_SPACE + (SEQ_SPACE - 1 - sequence)`

- `SEQ_SPACE = 1 << 20`（104 万）：单榜成员数上限远小于此（`RankPeopleNum` 配置级），seq 永不溢出；
- desc 榜用 `ZREVRANGE/ZREVRANK`（composite 大者在前），asc 榜用 `ZRANGE/ZRANK`，
  复合键下两者代码同构，只差命令名；
- **score 上限约束**：`|score| < 2^53 / 2^20 ≈ 8.8×10^9`（composite 必须能精确存进
  double）。写入入口（Lua）做硬校验，越界返回错误并打 Warn——游戏积分场景远低于此上限；
- 解码：`score = composite / SEQ_SPACE`（整除），`sequence = SEQ_SPACE - 1 - composite % SEQ_SPACE`。

负数 score 同样成立（Lua `math.floor` 整除语义需用 `//`，迁移测试覆盖负分边界）。

## 3 · Key 布局变化

| Key | 现状 | 迁移后 |
|---|---|---|
| `rank:def:{code}` | STRING | 不变 |
| `rank:inst:{id}` | STRING | 不变 |
| `rank:mb:{id}` | HASH memberId→全量 JSON | **保留但瘦身**：只存元数据（`enterTime/updateTime/sequence/avatarInfo`），不再存 `score` |
| `rank:z:{id}` | — | **新增** ZSET memberId(str)→composite(double)。带 `{instanceId}` hash tag，与 mb 同 slot |
| `rank:seq:{id}` / `rank:settled:{id}` | STRING | 不变 |

mb 瘦身是可选优化（不瘦身也能跑：score 以 ZSET 为准，mb.score 仅冗余）；**第一阶段不瘦身**，降低 diff。

## 4 · 方法级改造映射（`RedisZSetService`）

新增 `RedisZSetService` 实现现有 `rank.Service` 接口（`interface.go`），与 `RedisService` 并存，
通过配置切换。逐方法：

| 方法 | 实现要点 |
|---|---|
| `RegisterRank` / `GetRank` / `DeleteRankDef` | 复制现有实现（含 defCache、ColdDataTTL、provider 恢复） |
| `OpenInstance` | 同现有（SETNX + TTL） |
| `GetInstance` / `UpdateInstance`（CAS） | 同现有 |
| `CloseInstance` | 同现有（seal 脚本不碰成员数据） |
| `BatchUpsertScore` | 单 Lua：`ZSCORE` 取旧 composite → 决定是否更新（AllowLower/ScoreOrder 比较的是**业务 score**，先解码再比）→ `INCR seq` → `ZADD composite` + `HSET mb`（新成员或元数据变更时）。返回新增计数。末尾 inst 元数据 + TTL pipeline 同现有 |
| `GetMemRank` | `ZREVRANK`（miss→nil）+ `ZSCORE` + `HGET mb` → 组装 snapshot。已结算走 settled 快照（不变） |
| `Range` | `ZREVRANGE start end WITHSCORES` + pipeline `HMGET` 元数据 → 按序组装 |
| `Snapshot` | `ZREVRANGE 0 -1 WITHSCORES` + pipeline `HGETALL mb`（一次）→ 组装（已排序，零 CPU） |
| `SettleInstance` | 快照来源换成 `Snapshot()`；settled 写入与 CAS 不变 |
| `RestoreMembers` | Lua 循环：`ZADD` + `HSET mb`，seq 推进同现有 |
| `DeleteInstance` / `ExpireInstance` | pipeline 集合加 `rank:z:{id}` |
| `SetRankDefProvider` | 同现有 |

**往返数对比**（单人写入 / 查询）：写 5→4 RTT（defCache 已省 1）；查名次 3 RTT 但
O(N)→O(log N)；前 K 名 3 RTT 且网络量 O(K)。

## 5 · 存量数据迁移

存量 `rank:mb` 里有 score。两条路径，**选 B**：

- **A. 离线迁移工具**：扫描 Mongo `rank_score`/`rank_settled` 重建 ZSET。需要停写窗口或双写，操作重；
- **B. 懒加载双读（推荐）**：`RedisZSetService` 在所有读路径加一步「`EXISTS rank:z` 为假且
  `EXISTS rank:mb` 为真 → 从 mb 重建 ZSET（score+seq 复合，HGETALL 一次）并设 TTL」。
  冷数据本就没人读（不会触发），热数据第一次读时转换，**零停机、零工具**。`ensureLoaded` /
  `recoverGroupData` 天然已经会做类似回填，把转换挂进这两处即可。

回滚：开关切回 `RedisService`，ZSET key 由 TTL/清理流程自然消退（或一次性 DEL `rank:z:*` 前缀，
用注册表遍历，不 SCAN）。

## 6 · 开关与灰度

```go
// common/rank/factory.go
func NewServiceWithBackend(rdb *goredis.Redis, backend string) rank.Service {
    switch backend {
    case "zset": return NewRedisZSetService(rdb)
    default:     return NewRedisService(rdb)
    }
}
```

- socialserver `internal/server.go` 读取 yaml 新字段 `rankBackend`（默认 `hash` = 现状）；
- 上线顺序：① 合入代码（默认 hash，行为零变化）→ ② 测试环境切 `zset` 跑全量回归 →
  ③ 单游戏灰度 → ④ 全量；
- GameServer 若也使用 `common/rank`，不受影响（不改动 `RedisService` 行为）。

## 7 · 测试矩阵

1. 现有 `service_redis_miniredis_test.go` 的全部用例**参数化复用**到 ZSET 实现
   （table-driven：同一断言跑两个 backend）；
2. 专项用例：
   - 排序等价性：随机 1000 成员（含大量平分、负分、AllowLower 两态），两个实现 Snapshot 逐字节一致；
   - 复合键边界：`score = ±8.8e9` 邻域写入报错；`seq` 达到 SEQ_SPACE-1 后行为；
   - 懒加载转换：只写 mb（模拟存量）→ 读路径触发转换 → 名次与直写 ZSET 一致；
   - TTL 对等：所有 key 的 TTL 断言与 hash 版测试完全一致（第 02 条原则不变）；
   - 结算幂等、def 过期恢复、跨节点并发 upsert（现有套件已覆盖的语义全部保留）。

## 8 · 风险与对策

| 风险 | 对策 |
|---|---|
| Lua cjson/double 精度（composite 越界） | 写入入口硬校验 + 越界即拒；测试中钉边界 |
| 集群模式 EVALSHA 逐节点失效 | 已实现的 `EvalCached` NOSCRIPT 自愈直接复用 |
| 懒加载转换期间并发写丢失 | 转换用 Lua 原子完成（`ZADD` 幂等），或先设"转换中"标记拒绝读，二选一在实现时定 |
| 机器人 tick 依赖 `Range(0,-1)` 取榜一 | ZSET 版改 `ZREVRANGE 0 0`，engine 侧 `tickGroupScores` 相应改调（开关内处理） |
| 迁移后回滚期间双格式并存 | hash 实现不读 `rank:z`，互不影响；Redis 容量短暂双份（mb 保留期由 TTL 控制） |

## 9 · 工作量估算

- `service_redis_zset.go`：约 600-800 行（含 Lua）；
- 懒加载转换 + factory + 开关接线：约 200 行；
- 参数化测试 + 专项用例：约 400 行；
- 合计一个独立 PR，评审后灰度上线。
