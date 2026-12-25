package engine

import "context"

// FillerDriver 填充者驱动：在真实玩家不足时为分组注入虚拟成员（如机器人）并推进其积分与状态。
// engine.Service 只依赖本接口——新增填充者类型（NPC、联盟分身等）只需实现接口并在
// NewService 装配，Service 主体零改动。配置不含任何填充者时 Enabled() 返回 false，
// Spawn/TickAll 自然短路（等价于原 hasRobots()=false 的行为）。
//
// 实现要求：Enabled/Spawn/TickAll 会被 Tick（s.mu 之外）与 UpsertScore（写锁段内外都有可能）
// 并发调用，内部状态必须用 atomic.Value 等无锁结构或自行加锁。
type FillerDriver interface {
	// Enabled 报告当前配置下该驱动是否会实际生成填充成员。
	Enabled() bool

	// Spawn 首个真实玩家进入分组时生成填充成员（初始积分入榜 + 状态持久化）。
	Spawn(ctx context.Context, groupID int32, capacity int32, now int64) error

	// TickAll 推进本服务所有未结算分组的填充成员（每秒一次；多节点单秒锁由 Service 侧持有）。
	TickAll(ctx context.Context, nowMs int64)

	// ConfigChanged 配置文件热加载后刷新驱动的配置。
	// 空切片表示该项未变更（UpdateConfig 过滤零值的语义），驱动须保留旧值。
	ConfigChanged(tiers []RobotTierCfg, infos []RobotInfoEntry)
}
