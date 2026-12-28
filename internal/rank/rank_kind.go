package rankservice

import (
	"context"
	"fmt"

	"common/gameid"
	commonrank "common/rank"
	"common/rank/engine"
	"golib/gpool"
	goredis "golib/redis"
	"golib/zaplog"
	"socialserver/internal/rank/periodic"
)

// QueryMode 是 ResolveQuery 的查询路由结果。
type QueryMode int

const (
	// QueryLive 使用当前活跃的引擎服务（Service 为 nil 表示文档存在但服务尚未加载）。
	QueryLive QueryMode = iota
	// QueryHistorical 路由到历史轮次数据（由 HistoricalQuery 实现读取 MongoDB/Redis）。
	QueryHistorical
	// QueryNotFound 排行榜确实不存在（内存、周期状态、MongoDB 配置文档均无）。
	QueryNotFound
)

// QueryRoute 是一次查询请求的路由结果。
type QueryRoute struct {
	Mode    QueryMode
	Kind    RankKind
	Service *engine.Service
	Round   int32
}

// LiveRoute 是 UpsertScore 等写入请求的路由结果（ResolveLive）：
// 把「轮次一致性校验」与「取当前引擎服务」合并为一次调用。
type LiveRoute struct {
	Service       *engine.Service
	CurrentRound  int32
	RoundMismatch bool // 请求携带的 round > 0 且与当前轮不一致
	TrulyNotFound bool // 内存/周期状态/MongoDB 均无该排行榜
}

// RankKind 一种排行榜类型的策略。新增类型（如里程碑榜）实现本接口并在 Manager.initKinds 注册即可，
// 查询路由、轮次信息、文档恢复都按类型分派，Manager 不再硬编码类型分支。
type RankKind interface {
	// Kind 返回类型编号（RankTypeOnce / RankTypePeriodic ...）。
	Kind() int32
	// Register 注册活动（Manager 已完成配置补齐与文件填充）。
	Register(ctx context.Context, bizKey string, cfg engine.Config) error
	// Remove 清理该类型的私有运行状态（内存状态、Redis 元数据等）。
	Remove(bizKey string)
	// Tick 执行该类型的周期任务（每 tick 调用一次）。
	Tick(ctx context.Context, now int64)
	// RestoreFromDoc 在从持久化文档/广播恢复逻辑活动时调用：
	// 刷新类型私有状态；若内存中已有服务落后于持久化状态则替换之。
	RestoreFromDoc(ctx context.Context, bizKey string, cfg engine.Config, extra map[string]any, existing *engine.Service)
	// PrepareServiceConfig 在构造引擎服务前改写配置（如周期榜把活动时间替换为当前轮窗口）。
	PrepareServiceConfig(bizKey string, cfg *engine.Config)
	// Resolve 把 (bizKey, round) 路由到当前服务或历史路径。
	Resolve(bizKey string, round int32, svc *engine.Service) QueryRoute
	// CurrentRound 返回当前轮次（一次性排行榜恒为 1）。
	CurrentRound(bizKey string) int32
	// RoundInfos 返回轮次摘要列表（一次性排行榜返回虚拟第 1 轮）。
	RoundInfos(bizKey string, svc *engine.Service) (int32, []RoundInfo, error)
	// CurrentRoundInfo 返回当前轮次信息（一次性排行榜返回虚拟第 1 轮）。
	CurrentRoundInfo(bizKey string, svc *engine.Service) (RoundInfo, error)
}

// HistoricalQuery 可选接口：支持历史轮次查询与领奖的类型。
type HistoricalQuery interface {
	HistoricalRoundList(ctx context.Context, gameId int32, bizType string, actID, round int32, userID int64, start, end int64) ([]commonrank.RankMemberSnapshot, *commonrank.RankMemberSnapshot, error)
	HistoricalRewardUsers(ctx context.Context, gameId int32, bizType string, actID, round int32) ([]int64, error)
	HistoricalClaimStatus(gameId int32, bizType string, actID, round int32, userID int64) (claimed bool, claimTime int64, err error)
	ClaimHistoricalReward(gameId int32, bizType string, actID, round int32, userID int64) (claimed bool, claimTime int64, err error)
}

// PeriodicView 周期排行榜展示信息（GM 配置页使用）。
type PeriodicView struct {
	CycleMinutes   int32
	CurrentRound   int32
	TotalOpenTime  int64
	TotalCloseTime int64
}

const defaultRound int32 = 1

// virtualRoundInfo 构造一次性排行榜的虚拟第 1 轮信息（统一收口处）。
func virtualRoundInfo(svc *engine.Service) RoundInfo {
	cfg := svc.GetConfig()
	return RoundInfo{
		Round:     defaultRound,
		OpenTime:  cfg.OpenTime,
		CloseTime: cfg.CloseTime,
		Settled:   svc.IsSettled(),
		Current:   true,
	}
}

// --- Manager 与类型注册表 ---

// initKinds 初始化类型注册表。测试构造 Manager 字面量后也可调用以注入周期处理器。
func (m *Manager) initKinds(rdb *goredis.Redis, dao *engine.DAO) {
	m.kinds = map[int32]RankKind{
		RankTypeOnce: &onceKind{m: m},
	}
	ph := periodic.NewHandler(rdb, dao, m)
	m.kinds[RankTypePeriodic] = &periodicKind{m: m, handler: ph}
}

// setCycleProvider 注入周期配置读取器（配置文件变更后下一期自动生效）。
func (m *Manager) setCycleProvider(fn func(gameId int32, bizType string) (int32, bool)) {
	if pk := m.periodicKind(); pk != nil {
		pk.handler.SetCycleProvider(fn)
	}
}

func (m *Manager) periodicKind() *periodicKind {
	if m == nil || m.kinds == nil {
		return nil
	}
	pk, _ := m.kinds[RankTypePeriodic].(*periodicKind)
	return pk
}

func (m *Manager) periodicHandler() *periodic.Handler {
	if pk := m.periodicKind(); pk != nil {
		return pk.handler
	}
	return nil
}

// kindByType 返回指定类型编号的策略；注册表未初始化时退化到内置默认实现。
func (m *Manager) kindByType(t int32) RankKind {
	if m != nil && m.kinds != nil {
		if k := m.kinds[t]; k != nil {
			return k
		}
	}
	if t == RankTypePeriodic {
		if pk := m.periodicKind(); pk != nil {
			return pk
		}
		return nil
	}
	return &onceKind{m: m}
}

// kindFor 根据内存中的类型记录（优先）、周期状态兜底决定一个逻辑键对应哪种类型。
func (m *Manager) kindFor(bizKey string) RankKind {
	if m == nil {
		return nil
	}
	m.mu.RLock()
	t, ok := m.serviceKinds[bizKey]
	m.mu.RUnlock()
	if ok {
		if k := m.kindByType(t); k != nil {
			return k
		}
	}
	// 兜底：周期状态存在即视为周期榜（兼容未记录类型的路径）。
	if pk := m.periodicKind(); pk != nil && pk.handler.GetState(bizKey) != nil {
		return pk
	}
	return m.kindByType(RankTypeOnce)
}

// periodicState 读取逻辑键对应的周期状态（非周期或无状态返回 nil）。
func (m *Manager) periodicState(bizKey string) *PeriodicState {
	if pk := m.periodicKind(); pk != nil {
		return pk.handler.GetState(bizKey)
	}
	return nil
}

// ResolveQuery 按类型路由 (gameId, bizType, actID, round) 的查询请求。
func (m *Manager) ResolveQuery(gameId int32, bizType BizType, actID int32, round int32) QueryRoute {
	if m == nil {
		return QueryRoute{Mode: QueryNotFound}
	}
	bizKey := NewGameBizKey(gameId, bizType, actID).String()
	svc := m.GetEngineService(gameId, bizType, actID)
	kind := m.kindFor(bizKey)
	if kind == nil {
		return QueryRoute{Mode: QueryNotFound}
	}
	route := kind.Resolve(bizKey, round, svc)
	if route.Mode == QueryNotFound {
		return route
	}
	if route.Mode == QueryLive && route.Service == nil {
		if m.IsRankTrulyNotFound(gameId, bizType, actID) {
			route.Mode = QueryNotFound
		}
	}
	return route
}

// ResolveLive 把 UpsertScore 的「轮次一致性校验」与「取当前引擎服务」合并为一次解析。
func (m *Manager) ResolveLive(gameId int32, bizType BizType, actID int32, round int32) LiveRoute {
	if m == nil {
		return LiveRoute{TrulyNotFound: true}
	}
	bizKey := NewGameBizKey(gameId, bizType, actID).String()
	kind := m.kindFor(bizKey)
	curRound := defaultRound
	if kind != nil {
		curRound = kind.CurrentRound(bizKey)
	}
	out := LiveRoute{
		CurrentRound:  curRound,
		RoundMismatch: round > 0 && round != curRound,
	}
	// 写入只看当前轮的活跃服务：当前轮服务不可用（已结算/已清理）时无法计分。
	if svc := m.GetEngineService(gameId, bizType, actID); svc != nil {
		out.Service = svc
		return out
	}
	out.TrulyNotFound = m.IsRankTrulyNotFound(gameId, bizType, actID)
	return out
}

// HistoricalQueryFor 返回支持历史查询的策略；不支持时返回 nil。
func (m *Manager) HistoricalQueryFor(kind RankKind) HistoricalQuery {
	if hq, ok := kind.(HistoricalQuery); ok {
		return hq
	}
	return nil
}

func (m *Manager) setServiceKind(bizKey string, kind int32) {
	if m == nil {
		return
	}
	m.mu.Lock()
	if m.serviceKinds == nil {
		m.serviceKinds = make(map[string]int32)
	}
	m.serviceKinds[bizKey] = kind
	m.mu.Unlock()
}

func (m *Manager) clearServiceKind(bizKey string) {
	if m == nil {
		return
	}
	m.mu.Lock()
	delete(m.serviceKinds, bizKey)
	m.mu.Unlock()
}

// RankTypeOf 返回一个排行榜的类型（统一事实来源）：
// 内存类型记录（注册/文档恢复时写入）→ 周期状态兜底 → RankBase.json 配置兜底 → 一次性。
func (m *Manager) RankTypeOf(gameId int32, bizType BizType, actID int32) int32 {
	if m == nil {
		return RankTypeOnce
	}
	bizKey := NewGameBizKey(gameId, bizType, actID).String()
	m.mu.RLock()
	t, ok := m.serviceKinds[bizKey]
	m.mu.RUnlock()
	if ok && t != 0 {
		return t
	}
	if m.periodicState(bizKey) != nil {
		return RankTypePeriodic
	}
	if rt, _, err := LoadRankTypeAndCycle(gameid.GameId(gameId), bizType); err == nil && rt != 0 {
		return rt
	}
	return RankTypeOnce
}

// GetPeriodicView 返回周期排行榜的展示信息（非周期活动返回 false）。
func (m *Manager) GetPeriodicView(gameId int32, bizType BizType, actID int32) (PeriodicView, bool) {
	if m == nil {
		return PeriodicView{}, false
	}
	bizKey := NewGameBizKey(gameId, bizType, actID).String()
	state := m.periodicState(bizKey)
	if state == nil {
		return PeriodicView{}, false
	}
	curCycle, roundOpen, roundClose := state.SnapshotWindow()
	cycle := curCycle
	if roundClose > roundOpen {
		// 用当前轮实际窗口时长计算周期（最后一轮截断、周期变更后更准确）。
		cycle = int32((roundClose - roundOpen) / (60 * 1000))
	}
	curRound := defaultRound
	if pk := m.periodicKind(); pk != nil {
		curRound = pk.handler.ResolveCurrentRound(state)
	}
	totalOpen, totalClose := state.GetTotalTimes()
	return PeriodicView{
		CycleMinutes:   cycle,
		CurrentRound:   curRound,
		TotalOpenTime:  totalOpen,
		TotalCloseTime: totalClose,
	}, true
}

// --- 一次性排行榜类型 ---

type onceKind struct {
	m *Manager
}

func (k *onceKind) Kind() int32 { return RankTypeOnce }

func (k *onceKind) Register(ctx context.Context, bizKey string, cfg engine.Config) error {
	if _, err := k.m.registerEngine(ctx, cfg.GameID, BizType(cfg.BizType), cfg); err != nil {
		return err
	}
	k.m.publishRankCreate(bizKey, cfg, nil)
	return nil
}

func (k *onceKind) Remove(bizKey string) {}

func (k *onceKind) Tick(ctx context.Context, now int64) {}

func (k *onceKind) RestoreFromDoc(ctx context.Context, bizKey string, cfg engine.Config, extra map[string]any, existing *engine.Service) {
}

func (k *onceKind) PrepareServiceConfig(bizKey string, cfg *engine.Config) {}

func (k *onceKind) Resolve(bizKey string, round int32, svc *engine.Service) QueryRoute {
	if svc != nil {
		return QueryRoute{Mode: QueryLive, Kind: k, Service: svc, Round: defaultRound}
	}
	return QueryRoute{Mode: QueryLive, Kind: k}
}

func (k *onceKind) CurrentRound(bizKey string) int32 { return defaultRound }

func (k *onceKind) RoundInfos(bizKey string, svc *engine.Service) (int32, []RoundInfo, error) {
	if svc == nil {
		return 0, nil, fmt.Errorf("service not found: %s", bizKey)
	}
	return defaultRound, []RoundInfo{virtualRoundInfo(svc)}, nil
}

func (k *onceKind) CurrentRoundInfo(bizKey string, svc *engine.Service) (RoundInfo, error) {
	if svc == nil {
		return RoundInfo{}, fmt.Errorf("service not found: %s", bizKey)
	}
	return virtualRoundInfo(svc), nil
}

// --- 周期排行榜类型 ---

type periodicKind struct {
	m       *Manager
	handler *periodic.Handler
}

func (k *periodicKind) Kind() int32 { return RankTypePeriodic }

func (k *periodicKind) Register(ctx context.Context, bizKey string, cfg engine.Config) error {
	bizType := BizType(cfg.BizType)
	_, cycleMinutes, err := LoadRankTypeAndCycle(gameid.GameId(cfg.GameID), bizType)
	if err != nil {
		return err
	}
	created, err := k.handler.Register(ctx, string(bizType), bizKey, cfg, cycleMinutes)
	if err != nil {
		return err
	}
	// 只有真正持锁创建成功的节点才广播带 Extra 的创建事件。
	// 未持锁节点此时本地还没 state，广播出去的是无 Extra 文档，其他节点会误判为一次性榜。
	if !created {
		return nil
	}
	var extra map[string]any
	if state := k.handler.GetState(bizKey); state != nil {
		extra = state.ToSavedState().ToExtra()
	}
	k.m.publishRankCreate(bizKey, cfg, extra)
	return nil
}

func (k *periodicKind) Remove(bizKey string) {
	k.handler.RemoveState(bizKey)
}

func (k *periodicKind) Tick(ctx context.Context, now int64) {
	k.handler.TickAll(ctx, now)
}

// applySavedState 在本地缺失或落后于持久化状态时恢复 PeriodicState。
func (k *periodicKind) applySavedState(bizKey string, cfg engine.Config, saved periodic.SavedState) {
	existing := k.handler.GetState(bizKey)
	if existing != nil && existing.GetCurrentRound() >= saved.CurrentRound {
		// 其他节点（GM 修改总时间 / 广播同步）更新了活动总时间窗口：同轮次下同步到本地状态，
		// 不回溯当前轮已保存的窗口；轮次落后时下面会整体重建状态。
		if existing.GetCurrentRound() == saved.CurrentRound && saved.TotalOpenTime > 0 && saved.TotalCloseTime > 0 {
			curOpen, curClose := existing.GetTotalTimes()
			if curOpen != saved.TotalOpenTime || curClose != saved.TotalCloseTime {
				existing.ApplyTotalTimes(&saved.TotalOpenTime, &saved.TotalCloseTime, nil)
			}
		}
		k.handler.InvalidateMetaCache(bizKey)
		return
	}
	ps := periodic.StateFromSaved(cfg.GameID, cfg.BizType, cfg.ActID, saved)
	k.handler.SetState(bizKey, ps)
	k.handler.InvalidateMetaCache(bizKey)
	// 清理历史轮次残留的 Redis 热数据（重启后 in-memory timer 已丢失）。
	k.handler.CleanupHistoricalRounds(ps)
	if k.m.dao != nil {
		saved := ps.ToSavedState()
		setFields, maxFields := saved.ExtraMonotonicFields()
		if err := k.m.dao.UpdateRankConfigExtraMonotonic(bizKey, setFields, maxFields); err != nil {
			zaplog.LoggerSugar.Warnf("rank: save periodic state %s: %v", bizKey, err)
		}
	}
}

func (k *periodicKind) RestoreFromDoc(ctx context.Context, bizKey string, cfg engine.Config, extra map[string]any, existing *engine.Service) {
	saved, ok := periodic.SavedStateFromExtra(extra)
	if !ok {
		return
	}
	if existing == nil {
		k.applySavedState(bizKey, cfg, saved)
		return
	}
	curRound, isRound := periodic.ParseRoundScope(existing.GetConfig().Scope)
	if !isRound {
		// 类型切换 2→1 后残留的旧文档（异步删除尚未落盘）：不能用旧周期状态污染内存。
		return
	}
	k.applySavedState(bizKey, cfg, saved)
	if curRound <= 0 || curRound >= saved.CurrentRound {
		return
	}
	// 另一节点已推进轮次，本节点服务落后：替换为当前轮服务。
	// 否则 canUpdateScore 用旧 CloseTime 判断，会误报 ErrInstanceClosed。
	roundCfg := existing.GetConfig()
	roundCfg.OpenTime = saved.RoundOpenTime
	roundCfg.CloseTime = saved.RoundCloseTime
	roundCfg.GameEndTime = saved.RoundCloseTime
	roundCfg.Scope = periodic.RoundScope(saved.CurrentRound)
	roundCfg.CreateTime = saved.RoundOpenTime
	newSvc, err := k.m.replaceSubService(ctx, BizType(cfg.BizType), bizKey, roundCfg)
	if err != nil {
		zaplog.LoggerSugar.Warnf("rank: restore replace stale periodic service %s round %d→%d: %v",
			bizKey, curRound, saved.CurrentRound, err)
		return
	}
	zaplog.LoggerSugar.Infof("rank: restore replaced stale periodic service %s round %d→%d",
		bizKey, curRound, saved.CurrentRound)
	if newSvc != nil {
		// 单点 WarmUp 可丢弃：池满时由后续懒加载/下一轮 syncLoop 兜底。
		localNewSvc := newSvc
		if err := submitWarmUp(context.Background(), localNewSvc); err != nil {
			zaplog.LoggerSugar.Warnf("rank: restore warmup submit failed key=%s: %v", bizKey, err)
		}
	}
}

// submitWarmUp 把 WarmUp 交给全局协程池；池未初始化（单测）或已满/关闭时直接同步执行，
// 避免 gpool.Global 为 nil 时 panic，也避免异步预热被静默丢弃。
func submitWarmUp(ctx context.Context, svc *engine.Service) error {
	if svc == nil {
		return nil
	}
	if gpool.Global == nil {
		svc.WarmUp(ctx)
		return nil
	}
	return gpool.Global.Submit(func() { svc.WarmUp(ctx) })
}

func (k *periodicKind) PrepareServiceConfig(bizKey string, cfg *engine.Config) {
	state := k.handler.GetState(bizKey)
	if state == nil {
		return
	}
	saved := state.ToSavedState()
	cfg.OpenTime = saved.RoundOpenTime
	cfg.CloseTime = saved.RoundCloseTime
	cfg.GameEndTime = saved.RoundCloseTime
	cfg.Scope = periodic.RoundScope(saved.CurrentRound)
}

func (k *periodicKind) Resolve(bizKey string, round int32, svc *engine.Service) QueryRoute {
	state := k.handler.GetState(bizKey)
	if state == nil {
		if svc != nil {
			return QueryRoute{Mode: QueryLive, Kind: k, Service: svc}
		}
		// 无内存状态且无活跃服务：可能是已过期（>7天）的周期活动。
		// 懒加载 MongoDB 配置文档，若含周期状态则路由到历史查询路径。
		if k.m.dao != nil {
			if doc, ok, err := k.m.dao.LoadRankConfig(bizKey); err == nil && ok {
				if _, has := periodic.SavedStateFromExtra(doc.Extra); has {
					return QueryRoute{Mode: QueryHistorical, Kind: k, Round: round}
				}
			}
		}
		return QueryRoute{Mode: QueryLive, Kind: k}
	}
	// 同时读本地 state 和 Redis，取较大值保证多节点一致性：
	// advanceRound 先写 Redis 再写 MongoDB，syncFromMongo 基于 MongoDB 更新本地 state，
	// 因此 Redis 值在短期内比本地 state 更新。
	curRound := state.GetCurrentRound()
	if redisCurRound := k.handler.GetCurRoundFromRedis(bizKey); redisCurRound > curRound {
		curRound = redisCurRound
	}
	effectiveRound := round
	if effectiveRound == 0 {
		effectiveRound = curRound
	}
	if effectiveRound < curRound {
		return QueryRoute{Mode: QueryHistorical, Kind: k, Round: round}
	}
	// 当前服务不存在或已全部结算（活动最后一轮结束后、重启恢复后等场景）时路由到历史路径，
	// 避免因 Redis 热数据已清理而出错。
	if svc == nil || svc.IsSettled() {
		return QueryRoute{Mode: QueryHistorical, Kind: k, Round: round}
	}
	return QueryRoute{Mode: QueryLive, Kind: k, Service: svc}
}

func (k *periodicKind) CurrentRound(bizKey string) int32 {
	state := k.handler.GetState(bizKey)
	if state == nil {
		return defaultRound
	}
	return k.handler.ResolveCurrentRound(state)
}

func (k *periodicKind) RoundInfos(bizKey string, svc *engine.Service) (int32, []RoundInfo, error) {
	state := k.handler.GetState(bizKey)
	if state == nil {
		if svc == nil {
			return 0, nil, fmt.Errorf("service not found: %s", bizKey)
		}
		return defaultRound, []RoundInfo{virtualRoundInfo(svc)}, nil
	}
	return k.handler.GetRoundInfos(state)
}

func (k *periodicKind) CurrentRoundInfo(bizKey string, svc *engine.Service) (RoundInfo, error) {
	state := k.handler.GetState(bizKey)
	if state == nil {
		if svc == nil {
			return RoundInfo{}, fmt.Errorf("service not found: %s", bizKey)
		}
		return virtualRoundInfo(svc), nil
	}
	return k.handler.GetCurrentRoundInfo(state)
}

// HistoricalQuery 实现（委托 periodic.Handler）。

func (k *periodicKind) HistoricalRoundList(ctx context.Context, gameId int32, bizType string, actID, round int32, userID int64, start, end int64) ([]commonrank.RankMemberSnapshot, *commonrank.RankMemberSnapshot, error) {
	return k.handler.GetHistoricalRoundList(ctx, gameId, bizType, actID, round, userID, start, end)
}

func (k *periodicKind) HistoricalRewardUsers(ctx context.Context, gameId int32, bizType string, actID, round int32) ([]int64, error) {
	return k.handler.GetHistoricalRewardUsers(ctx, gameId, bizType, actID, round)
}

func (k *periodicKind) HistoricalClaimStatus(gameId int32, bizType string, actID, round int32, userID int64) (bool, int64, error) {
	return k.handler.GetHistoricalClaimStatus(gameId, bizType, actID, round, userID)
}

func (k *periodicKind) ClaimHistoricalReward(gameId int32, bizType string, actID, round int32, userID int64) (bool, int64, error) {
	return k.handler.ClaimHistoricalReward(gameId, bizType, actID, round, userID)
}
