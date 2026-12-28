package rankservice

import (
	"context"
	"fmt"

	commonrank "common/rank"
	"common/rank/engine"
	"socialserver/internal/rank/periodic"
)

// RegisterRoundService 实现 periodic.ServiceRegistrar 接口，供 Handler 注册子轮服务。
func (m *Manager) RegisterRoundService(ctx context.Context, bizType, logicalKey string, cfg engine.Config) (*engine.Service, error) {
	return m.registerSubService(ctx, BizType(bizType), logicalKey, cfg)
}

// ReplaceRoundService 实现 periodic.ServiceRegistrar 接口，强制替换子轮服务（不走快速路径）。
// 用于轮次推进时创建新一轮服务，绕过 registerSubService 的"已存在则直接返回"保护。
func (m *Manager) ReplaceRoundService(ctx context.Context, bizType, logicalKey string, cfg engine.Config) (*engine.Service, error) {
	return m.replaceSubService(ctx, BizType(bizType), logicalKey, cfg)
}

// PublishRankState 实现 periodic.ServiceRegistrar 接口：广播逻辑活动配置与周期状态，
// 其他节点收到后立即同步轮次并替换落后的本地服务（RankUpdateChannel）。
func (m *Manager) PublishRankState(logicalKey string, cfg engine.Config, extra map[string]any) {
	m.publishRankUpdate(logicalKey, cfg, extra)
}

// GetEngineServiceByKey 实现 periodic.ServiceRegistrar 接口，按 logicalKey 返回引擎服务。
func (m *Manager) GetEngineServiceByKey(logicalKey string) *engine.Service {
	m.mu.RLock()
	defer m.mu.RUnlock()
	return m.engineServices[logicalKey]
}

// registerSubService 注册一个不写入 MongoDB 配置的 engine.Service，并存入 engineServices。
// logicalKey 为查找键（"g{gameId}_{bizType}:{actID}"）。
// BUG5 fix: 双重检查锁，保证并发注册时不覆盖已有服务。
func (m *Manager) registerSubService(ctx context.Context, bizType BizType, logicalKey string, cfg engine.Config) (*engine.Service, error) {
	svc, _, err := m.registerService(ctx, logicalKey, bizType, cfg, registerOptions{})
	return svc, err
}

// replaceSubService 与 registerSubService 相同，但不做存在检查，强制替换 engineServices 中的服务。
// 用于轮次推进时将 logicalKey 指向新一轮的 engine.Service。
func (m *Manager) replaceSubService(ctx context.Context, bizType BizType, logicalKey string, cfg engine.Config) (*engine.Service, error) {
	// 子轮服务沿用逻辑活动的类型（默认 periodic）。
	m.mu.RLock()
	prev := m.serviceKinds[logicalKey]
	m.mu.RUnlock()
	svc, _, err := m.registerService(ctx, logicalKey, bizType, cfg, registerOptions{replace: true})
	if err == nil {
		if prev == 0 {
			prev = RankTypePeriodic
		}
		m.setServiceKind(logicalKey, prev)
	}
	return svc, err
}

func (m *Manager) tickPeriodicActivities(ctx context.Context, now int64) {
	if m == nil {
		return
	}
	for _, kind := range m.kinds {
		if kind != nil {
			kind.Tick(ctx, now)
		}
	}
}

// GetPeriodicState 线程安全地读取 PeriodicState（供外部包使用）。
func (m *Manager) GetPeriodicState(gameId int32, bizType BizType, actID int32) *PeriodicState {
	if m == nil {
		return nil
	}
	return m.periodicState(NewGameBizKey(gameId, bizType, actID).String())
}

// GetResolvedCurrentRound 优先从 Redis 读取当前轮次，本地值仅作为兜底（一次性排行恒为 1）。
func (m *Manager) GetResolvedCurrentRound(gameId int32, bizType BizType, actID int32) int32 {
	if m == nil {
		return defaultRound
	}
	bizKey := NewGameBizKey(gameId, bizType, actID).String()
	kind := m.kindFor(bizKey)
	if kind == nil {
		return defaultRound
	}
	return kind.CurrentRound(bizKey)
}

// GetHistoricalRoundList 查询历史轮次的排行榜。
func (m *Manager) GetHistoricalRoundList(ctx context.Context, gameId int32, bizType BizType, actID int32, round int32, userID int64, start, end int64) ([]commonrank.RankMemberSnapshot, *commonrank.RankMemberSnapshot, error) {
	hq := m.historicalQueryOrNil(gameId, bizType, actID)
	if hq == nil {
		return nil, nil, fmt.Errorf("historical query not supported: bizType=%s actID=%d", bizType, actID)
	}
	return hq.HistoricalRoundList(ctx, gameId, string(bizType), actID, round, userID, start, end)
}

// GetHistoricalRewardUsers 查询历史轮次的入榜真实玩家 ID 列表。
func (m *Manager) GetHistoricalRewardUsers(ctx context.Context, gameId int32, bizType BizType, actID int32, round int32) ([]int64, error) {
	hq := m.historicalQueryOrNil(gameId, bizType, actID)
	if hq == nil {
		return nil, fmt.Errorf("historical query not supported: bizType=%s actID=%d", bizType, actID)
	}
	return hq.HistoricalRewardUsers(ctx, gameId, string(bizType), actID, round)
}

// GetHistoricalClaimStatus 查询历史轮次的奖励领取状态。
func (m *Manager) GetHistoricalClaimStatus(gameId int32, bizType BizType, actID int32, round int32, userID int64) (claimed bool, claimTime int64, err error) {
	hq := m.historicalQueryOrNil(gameId, bizType, actID)
	if hq == nil {
		return false, 0, fmt.Errorf("historical query not supported: bizType=%s actID=%d", bizType, actID)
	}
	return hq.HistoricalClaimStatus(gameId, string(bizType), actID, round, userID)
}

// ClaimHistoricalReward 为历史轮次记录奖励领取。
func (m *Manager) ClaimHistoricalReward(gameId int32, bizType BizType, actID int32, round int32, userID int64) (claimed bool, claimTime int64, err error) {
	hq := m.historicalQueryOrNil(gameId, bizType, actID)
	if hq == nil {
		return false, 0, fmt.Errorf("historical query not supported: bizType=%s actID=%d", bizType, actID)
	}
	return hq.ClaimHistoricalReward(gameId, string(bizType), actID, round, userID)
}

func (m *Manager) historicalQueryOrNil(gameId int32, bizType BizType, actID int32) HistoricalQuery {
	if m == nil {
		return nil
	}
	kind := m.kindFor(NewGameBizKey(gameId, bizType, actID).String())
	if kind == nil {
		return nil
	}
	return m.HistoricalQueryFor(kind)
}

// GetRoundInfos 返回活动的轮次摘要列表（按轮次升序）。一次性排行榜返回虚拟单轮。
func (m *Manager) GetRoundInfos(gameId int32, bizType BizType, actID int32) (currentRound int32, rounds []periodic.RoundInfo, err error) {
	bizKey := NewGameBizKey(gameId, bizType, actID).String()
	kind := m.kindFor(bizKey)
	if kind == nil {
		return 0, nil, fmt.Errorf("service not found: bizType=%s actID=%d", bizType, actID)
	}
	return kind.RoundInfos(bizKey, m.GetEngineService(gameId, bizType, actID))
}

// GetCurrentRoundInfo 直接返回活动当前轮次信息，不枚举所有轮次。一次性排行榜返回虚拟单轮。
func (m *Manager) GetCurrentRoundInfo(gameId int32, bizType BizType, actID int32) (periodic.RoundInfo, error) {
	bizKey := NewGameBizKey(gameId, bizType, actID).String()
	kind := m.kindFor(bizKey)
	if kind == nil {
		return periodic.RoundInfo{}, fmt.Errorf("service not found: bizType=%s actID=%d", bizType, actID)
	}
	return kind.CurrentRoundInfo(bizKey, m.GetEngineService(gameId, bizType, actID))
}

// ResolveEngineService 根据 bizType/actID/round 返回对应的引擎服务和是否为历史查询。
// round=0 表示当前轮。保留给旧调用方；新代码请使用 ResolveQuery。
func (m *Manager) ResolveEngineService(gameId int32, bizType BizType, actID int32, round int32) (svc *engine.Service, isHistorical bool) {
	route := m.ResolveQuery(gameId, bizType, actID, round)
	switch route.Mode {
	case QueryHistorical:
		return nil, true
	case QueryNotFound:
		return nil, false
	default:
		return route.Service, false
	}
}

// FallbackClaimReward 为一次性排行榜在服务不在内存时（>7天后重启或GM删除前）直接走 Store/DAO 路径。
func (m *Manager) FallbackClaimReward(gameId int32, bizType BizType, actID int32, userID int64, now int64) (bool, int64, error) {
	bizId := periodic.FormatBizId(gameId, string(bizType), actID)
	store := engine.NewStore(m.rdb, m.dao, bizId, nil)
	return store.AtomicClaim(userID, now)
}

// FallbackGetClaimStatus 为一次性排行榜在服务不在内存时直接走 Store/DAO 路径查询领奖状态。
func (m *Manager) FallbackGetClaimStatus(gameId int32, bizType BizType, actID int32, userID int64) (bool, int64, error) {
	bizId := periodic.FormatBizId(gameId, string(bizType), actID)
	store := engine.NewStore(m.rdb, m.dao, bizId, nil)
	ct, found, err := store.GetClaim(userID)
	if err != nil {
		return false, 0, err
	}
	return found, ct, nil
}

// 编译期确保 Manager 实现 periodic.ServiceRegistrar。
var _ periodic.ServiceRegistrar = (*Manager)(nil)
