package rankservice

import (
	"context"

	commonrank "common/rank"
)

// RankBizService 跨业务聚合接口。
// 所有业务排行榜服务（balloon、egg 等）通过适配器实现此接口，
// 使 Manager 能够统一管理生命周期和聚合查询。
type RankBizService interface {
	BizType() string
	GetMemberRank(ctx context.Context, userID int64) (*commonrank.RankMemberSnapshot, int32, error)
	Tick(ctx context.Context, now int64) error
	IsSettled() bool
	// NeedsTick 报告 now 这一秒是否有事可做，供 Manager.tickServices 提交协程池前
	// 做廉价过滤（见 engine.Service.NeedsTick）。必须只读原子状态、不得阻塞。
	NeedsTick(now int64) bool
}
