package periodic

import (
	"context"
	"encoding/json"
	"fmt"
	"sort"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	commonrank "common/rank"
	"common/rank/engine"
	rediskeys "common/redis"
	"golib/gpool"
	goredis "golib/redis"
	"golib/zaplog"
)

// ServiceRegistrar 由 Manager 实现并注入给 Handler，用于注册新轮次子服务。
// 使用 string 而非 rankservice.BizType，避免循环引用。
type ServiceRegistrar interface {
	RegisterRoundService(ctx context.Context, bizType, logicalKey string, cfg engine.Config) (*engine.Service, error)
	ReplaceRoundService(ctx context.Context, bizType, logicalKey string, cfg engine.Config) (*engine.Service, error)
	GetEngineServiceByKey(logicalKey string) *engine.Service
	// PublishRankState 广播逻辑活动的配置与私有状态，让其他节点立即同步轮次。
	PublishRankState(logicalKey string, cfg engine.Config, extra map[string]any)
}

// PeriodicMeta 存储在 Redis 中的周期活动元数据，用于在 MongoDB 数据不可用时从 Redis 恢复活动。
type PeriodicMeta struct {
	TotalOpenTime    int64
	TotalCloseTime   int64
	CycleMinutes     int32
	BaseCycleMinutes int32
	RoundOpenTime    int64
	RoundCloseTime   int64
}

// Handler 封装周期排行榜的所有运行时逻辑，由 Manager 通过组合持有。
type Handler struct {
	mu       sync.RWMutex
	states   map[string]*PeriodicState
	rdb      *goredis.Redis
	dao      *engine.DAO
	registry ServiceRegistrar

	// cycleProvider 提供动态读取配置文件的 cycleMinutes，用于支持配置变更后下一期生效。
	// 返回 (cycleMinutes, ok)，ok=false 表示读取失败或配置不存在。
	cycleProvider func(gameId int32, bizType string) (int32, bool)

	// timers 追踪 advanceRound 中调度的延迟清理 timer，供 Clear() 优雅关闭时统一 Stop()，
	// 防止 Server 关闭后 timer 到期仍对已关闭的 Redis 连接发 EXPIRE/DEL 命令
	// （见 docs/rank_optimization.md 第 07 条）。
	timers []*time.Timer

	// metaCache 缓存 GetPeriodicMetaFromRedis 的结果（TickAll 专用）。
	// TickAll 每 tick（1s）对每个周期活动读一次 meta，而 meta 只在配置变更/轮次推进时才变，
	// 5s 陈旧窗口内读旧值无害（cycleMinutes 同步本就允许滞后）。
	metaCache   map[string]metaCacheEntry
	metaCacheMu sync.Mutex

	// curRoundCache 缓存 RPC 读路径（ResolveCurrentRound / GetCurrentRoundInfo /
	// resolveHistoricalRound）的当前轮号（P3）：每个排行列表请求原本都要一次 Redis GET。
	// TickAll 仍直读 Redis（它要尽快感知其他节点的推进）；本地写入时主动失效。
	curRoundCacheMu sync.Mutex
	curRoundCache   map[string]curRoundCacheEntry
}

// curRoundCacheTTL 是 RPC 读路径当前轮号本地缓存的有效期。
const curRoundCacheTTL = 2 * time.Second

type curRoundCacheEntry struct {
	round  int32
	expiry time.Time
}

// metaCacheTTL 是 TickAll 读取周期元数据的本地缓存有效期。
const metaCacheTTL = 5 * time.Second

type metaCacheEntry struct {
	meta   PeriodicMeta
	ok     bool
	expiry time.Time
}

// getPeriodicMetaCached 带 5s 缓存的 GetPeriodicMetaFromRedis，仅供 TickAll 使用；
// 恢复路径（tryRecoverPeriodicFromRedis）仍直读 Redis，拿到最新值。
func (h *Handler) getPeriodicMetaCached(logicalKey string) (PeriodicMeta, bool) {
	h.metaCacheMu.Lock()
	if e, ok := h.metaCache[logicalKey]; ok && time.Now().Before(e.expiry) {
		h.metaCacheMu.Unlock()
		return e.meta, e.ok
	}
	h.metaCacheMu.Unlock()

	meta, ok := h.GetPeriodicMetaFromRedis(logicalKey)
	h.metaCacheMu.Lock()
	if h.metaCache == nil {
		h.metaCache = make(map[string]metaCacheEntry)
	}
	h.metaCache[logicalKey] = metaCacheEntry{meta: meta, ok: ok, expiry: time.Now().Add(metaCacheTTL)}
	h.metaCacheMu.Unlock()
	return meta, ok
}

// NewHandler 创建 Handler。registry 由 Manager 实现并传入。
func NewHandler(rdb *goredis.Redis, dao *engine.DAO, registry ServiceRegistrar) *Handler {
	return &Handler{
		states:   make(map[string]*PeriodicState),
		rdb:      rdb,
		dao:      dao,
		registry: registry,
	}
}

// SetCycleProvider 设置动态周期读取器，用于在轮次推进时检测配置变更。
func (h *Handler) SetCycleProvider(fn func(gameId int32, bizType string) (int32, bool)) {
	h.cycleProvider = fn
}

// GetState 线程安全地读取 PeriodicState。
func (h *Handler) GetState(logicalKey string) *PeriodicState {
	h.mu.RLock()
	defer h.mu.RUnlock()
	return h.states[logicalKey]
}

// SetState 线程安全地写入 PeriodicState。
func (h *Handler) SetState(logicalKey string, s *PeriodicState) {
	h.mu.Lock()
	h.states[logicalKey] = s
	h.mu.Unlock()
}

// RemoveState 线程安全地删除 PeriodicState，同时清理 Redis 中的持久化键。
// 两个无 TTL 的 Redis 键（periodic_meta / periodic_cur_round）必须在删除时主动清理，
// 防止节点重启或排行榜类型切换后被 tryRecoverPeriodicFromRedis / syncFromRedis 误恢复。
func (h *Handler) RemoveState(logicalKey string) {
	h.mu.Lock()
	delete(h.states, logicalKey)
	h.mu.Unlock()
	if h.rdb != nil {
		_, _ = h.rdb.Del(curRoundRedisKey(logicalKey))
		_, _ = h.rdb.Del(periodicMetaRedisKey(logicalKey))
	}
	h.invalidateCurRoundCache(logicalKey)
}

// Clear 清空所有状态（用于关闭时清理），并 Stop() 所有仍在等待的延迟清理 timer，
// 防止 Server 已关闭后 timer 到期仍调用 CleanupLiveData 操作已关闭的 Redis 连接。
func (h *Handler) Clear() {
	h.mu.Lock()
	h.states = make(map[string]*PeriodicState)
	timers := h.timers
	h.timers = nil
	h.mu.Unlock()
	h.metaCacheMu.Lock()
	h.metaCache = nil
	h.metaCacheMu.Unlock()
	h.curRoundCacheMu.Lock()
	h.curRoundCache = nil
	h.curRoundCacheMu.Unlock()
	for _, t := range timers {
		t.Stop()
	}
}

// trackTimer 记录一个待触发的延迟清理 timer。
func (h *Handler) trackTimer(t *time.Timer) {
	h.mu.Lock()
	h.timers = append(h.timers, t)
	h.mu.Unlock()
}

// untrackTimer 在 timer 触发后将其从追踪列表中移除，避免列表无限增长。
func (h *Handler) untrackTimer(t *time.Timer) {
	h.mu.Lock()
	for i, existing := range h.timers {
		if existing == t {
			h.timers = append(h.timers[:i], h.timers[i+1:]...)
			break
		}
	}
	h.mu.Unlock()
}

// Register 注册周期排行榜活动：创建第一轮子服务并持久化状态。
// 使用 Redis 分布式锁防止多节点并发注册同一活动。
// 返回 created=true 表示本节点持有注册锁并真正创建了活动（调用方据此广播创建事件，
// 避免未持锁节点广播无 Extra 的文档，让其他节点误判为一次性榜）。
func (h *Handler) Register(ctx context.Context, bizType, logicalKey string, cfg engine.Config, cycleMinutes int32) (bool, error) {
	// BUG4: 在入口处校验，防止 CycleMinutes=0 导致无限循环推进轮次
	if cycleMinutes <= 0 {
		return false, fmt.Errorf("register periodic: cycleMinutes must be > 0, got %d", cycleMinutes)
	}

	// 快速路径（内存检查）
	h.mu.RLock()
	_, alreadyExists := h.states[logicalKey]
	h.mu.RUnlock()
	if alreadyExists {
		return false, nil
	}

	// 多节点分布式锁：防止两个节点同时注册同一活动
	registerLock := rediskeys.GetRankPeriodicRegisterKey(logicalKey)
	locked, lockErr := h.setNX(registerLock, 30*time.Second)
	if lockErr != nil || !locked {
		// 其他节点正在注册，syncFromMongo 会在 30s 内同步状态到本节点
		zaplog.LoggerSugar.Infof("rank periodic: register lock not acquired logicalKey=%s, will sync via mongo", logicalKey)
		return false, nil
	}

	state, err := NewPeriodicState(cfg.GameID, bizType, cfg.ActID, cycleMinutes, cfg.OpenTime, cfg.CloseTime)
	if err != nil {
		return false, fmt.Errorf("register periodic: %w", err)
	}

	roundOpen, roundClose := state.GetRoundWindow()
	roundCfg := cfg
	roundCfg.OpenTime = roundOpen
	roundCfg.CloseTime = roundClose
	roundCfg.GameEndTime = roundClose
	roundCfg.Scope = RoundScope(state.GetCurrentRound())

	if h.registry == nil {
		return false, fmt.Errorf("register periodic: registry is nil")
	}
	if _, err := h.registry.RegisterRoundService(ctx, bizType, logicalKey, roundCfg); err != nil {
		return false, fmt.Errorf("register periodic round%d: %w", state.GetCurrentRound(), err)
	}

	// 写锁下二次检查，防止并发写覆盖（BUG5）
	h.mu.Lock()
	if _, alreadyExists := h.states[logicalKey]; alreadyExists {
		h.mu.Unlock()
		return false, nil
	}
	h.states[logicalKey] = state
	h.mu.Unlock()

	// 初始 currentRound 写入 Redis，供其他节点快速同步
	h.setCurRoundInRedis(logicalKey, state.GetCurrentRound())
	// 周期元数据同步写入 Redis，用于重启后 MongoDB 不可用时的降级恢复
	h.setPeriodicMetaInRedis(logicalKey, state)

	if h.dao != nil {
		overallCfg := cfg
		overallCfg.Scope = ""
		saved := state.ToSavedState()
		setFields, maxFields := saved.ExtraMonotonicFields()
		if err := h.dao.SaveRankConfigWithMonotonicExtra(logicalKey, overallCfg, setFields, maxFields); err != nil {
			zaplog.LoggerSugar.Errorf("rank periodic: save config+state logicalKey=%s: %v", logicalKey, err)
		}
	}
	zaplog.LoggerSugar.Infof("rank periodic: registered bizType=%s actID=%d cycleMinutes=%d round=%d [%d, %d)",
		bizType, cfg.ActID, cycleMinutes, state.GetCurrentRound(), roundOpen, roundClose)
	return true, nil
}

// TickAll 在每次 tick 时检查所有周期活动，必要时推进轮次。
func (h *Handler) TickAll(ctx context.Context, now int64) {
	h.mu.RLock()
	states := make([]*PeriodicState, 0, len(h.states))
	for _, s := range h.states {
		states = append(states, s)
	}
	h.mu.RUnlock()

	for _, state := range states {
		// 同步周期：若 Redis meta 中的周期与本地不同，更新本地（用于未来轮次计算）。
		// 走 5s 本地缓存：本检查每 tick 每活动跑一次，meta 本身只在配置变更时变化。
		if meta, ok := h.getPeriodicMetaCached(state.StateLogicalKey()); ok {
			if meta.CycleMinutes > 0 && meta.CycleMinutes != state.GetCycleMinutes() {
				state.setCycleMinutes(meta.CycleMinutes)
			}
			// 其他节点（GM 改配置 / 推进节点）写入的最总时间窗口同步到本地，保证轮次计算一致。
			if curOpen, curClose := state.GetTotalTimes(); meta.TotalOpenTime > 0 && meta.TotalCloseTime > 0 &&
				(meta.TotalOpenTime != curOpen || meta.TotalCloseTime != curClose) {
				state.ApplyTotalTimes(&meta.TotalOpenTime, &meta.TotalCloseTime, nil)
			}
		}

		if !state.isRoundExpired(now) {
			continue
		}

		// 若 Redis 已反映更新的轮次，同步本地状态并替换落后的本地服务，避免全节点抢锁
		logicalKey := state.StateLogicalKey()
		redisRound := h.readCurRoundFromRedis(logicalKey)
		if redisRound > state.GetCurrentRound() {
			h.syncToRedisRound(ctx, state, redisRound)
			continue
		}

		h.advanceRound(ctx, state, now)
	}
}

// syncToRedisRound 把本地落后的 state 与服务同步到 Redis 中的最新轮次。
// 推进节点在写 curRound 之前已把新一轮窗口写入 periodic_meta，这里直接用该窗口，
// 避免落后节点按本地旧窗口重算导致时间不一致；随后替换本地 engine.Service，
// 否则本节点的写入/查询仍指向旧轮（旧 CloseTime 会误报 ErrInstanceClosed）。
func (h *Handler) syncToRedisRound(ctx context.Context, state *PeriodicState, redisRound int32) {
	if h.registry == nil {
		return
	}
	logicalKey := state.StateLogicalKey()
	meta, metaOK := h.GetPeriodicMetaFromRedis(logicalKey)
	if metaOK && meta.RoundOpenTime > 0 && meta.RoundCloseTime > meta.RoundOpenTime {
		state.AdvanceToRoundWindow(redisRound, meta.RoundOpenTime, meta.RoundCloseTime)
	} else {
		state.advanceToRound(redisRound)
	}
	h.invalidateCurRoundCache(logicalKey)

	svc := h.registry.GetEngineServiceByKey(logicalKey)
	if svc == nil {
		return
	}
	curRound, isRound := ParseRoundScope(svc.GetConfig().Scope)
	if !isRound {
		return
	}
	if curRound >= redisRound {
		return
	}
	open, close := state.GetRoundWindow()
	if open <= 0 || close <= open {
		return
	}
	roundCfg := svc.GetConfig()
	roundCfg.OpenTime = open
	roundCfg.CloseTime = close
	roundCfg.GameEndTime = close
	roundCfg.Scope = RoundScope(redisRound)
	roundCfg.CreateTime = 0
	newSvc, err := h.registry.ReplaceRoundService(ctx, state.BizType, logicalKey, roundCfg)
	if err != nil {
		zaplog.LoggerSugar.Warnf("rank periodic: syncToRedisRound replace logicalKey=%s round=%d err=%v",
			logicalKey, redisRound, err)
		return
	}
	if newSvc != nil {
		local := newSvc
		if err := submitWarmUp(ctx, local); err != nil {
			zaplog.LoggerSugar.Warnf("rank periodic: syncToRedisRound warmup submit failed logicalKey=%s: %v", logicalKey, err)
		}
	}
	zaplog.LoggerSugar.Infof("rank periodic: synced local service logicalKey=%s round=%d→%d", logicalKey, curRound, redisRound)
}

// advanceRound 结算当前轮，若活动未结束则推进到 now 所在轮（可能跨越多个被跳过的轮次）。
// 使用 Redis SETNX 保证多节点只有一个节点执行推进。
//
// 修复说明：
//   - BUG6: svc==nil 时提前 abort，避免用零值 Config 注册下一轮。
//   - BUG2: Settle 失败时不调度 CleanupLiveData，保留热数据供下次重试。
//   - BUG1: 先 ReplaceRoundService 成功后再调用 advanceToRound()，
//     注册失败时 state 保持不变，无脏状态。
func (h *Handler) advanceRound(ctx context.Context, state *PeriodicState, now int64) {
	if h.registry == nil {
		return
	}
	logicalKey := state.StateLogicalKey()
	currentRound := state.GetCurrentRound()

	// 动态锁 TTL：按分组数估算，最少 1 分钟，最多 5 分钟
	lockTTL := time.Minute
	if svc := h.registry.GetEngineServiceByKey(logicalKey); svc != nil {
		if groups := svc.ListGroups(); len(groups) > 30 {
			estimated := time.Duration(len(groups)*2) * time.Second
			if estimated > lockTTL {
				lockTTL = estimated
			}
		}
	}
	if lockTTL > 5*time.Minute {
		lockTTL = 5 * time.Minute
	}

	advanceLock := rediskeys.GetRankPeriodicAdvanceKey(logicalKey, currentRound)
	locked, err := h.setNX(advanceLock, lockTTL)
	if err != nil || !locked {
		return
	}

	svc := h.registry.GetEngineServiceByKey(logicalKey)
	// BUG6: svc==nil 无法结算也无法获取配置，提前退出，不修改 state
	if svc == nil {
		zaplog.LoggerSugar.Errorf("rank periodic: advanceRound svc=nil logicalKey=%s round=%d, skipping",
			logicalKey, currentRound)
		return
	}

	// 结算当前轮
	settleOK := svc.IsSettled()
	if !settleOK {
		if _, err := svc.Settle(ctx); err != nil {
			zaplog.LoggerSugar.Warnf("rank periodic: settle round=%d logicalKey=%s err=%v",
				currentRound, logicalKey, err)
			// BUG2: settle 失败 → 不设 TTL、不删热数据，保留数据供后续重试
		} else {
			settleOK = true
		}
	}

	// BUG2: 只有结算成功才安排清理
	if settleOK {
		h.setSettledTTLForRound(svc, state, currentRound)
		cleanDelay := time.Duration(cycleDurationMs(state.GetCycleMinutes())) * time.Millisecond
		svcToClean := svc
		// 用 atomic.Pointer 传递自引用：回调 goroutine 可能在 AfterFunc 返回（完成赋值）前
		// 就开始执行，直接闭包捕获 timer 变量是数据竞争（与 handler_timer_test 同一模式）。
		var timer atomic.Pointer[time.Timer]
		timer.Store(time.AfterFunc(cleanDelay, func() {
			h.untrackTimer(timer.Load())
			zaplog.LoggerSugar.Infof("rank periodic: cleanup live data logicalKey=%s round=%d", logicalKey, currentRound)
			svcToClean.CleanupLiveData()
		}))
		h.trackTimer(timer.Load())
	}

	if state.isActivityFinished(now) {
		zaplog.LoggerSugar.Infof("rank periodic: activity finished logicalKey=%s", logicalKey)
		return
	}

	// BUG1: 先计算目标轮窗口，不修改 state。
	// 目标轮不是 currentRound+1，而是直接由 now 反推（见 nextAdvanceRound）：
	// state 落后墙钟多轮时一跳到位，而不是每 tick 只走一轮。
	nextRound := state.nextAdvanceRound(now)
	cycleChanged := false
	curCycle := state.GetCycleMinutes()
	newCycle := curCycle

	// 动态更新 cycleMinutes：读取配置文件，如果不同则更新。
	// 本轮仍保持原周期运行；下一轮的窗口会使用新值。
	if h.cycleProvider != nil {
		if nc, ok := h.cycleProvider(state.GameID, state.BizType); ok && nc > 0 && nc != curCycle {
			newCycle = nc
			cycleChanged = true
			// 周期变更后，下一轮必须紧接当前轮（currentRound+1），避免：
			// 1) 周期变长时 computeRoundWindow 按 TotalOpenTime 算出远未来时间，导致时间空白
			// 2) 周期变短时 nextAdvanceRound 跳到远超 currentRound+1 的轮次，而该轮开始时间可能还在未来
			nextRound = state.GetCurrentRound() + 1
			zaplog.LoggerSugar.Infof("rank periodic: cycleMinutes will update logicalKey=%s nextRound=%d old=%d new=%d",
				logicalKey, nextRound, curCycle, newCycle)
		}
	}

	totalOpen, totalClose := state.GetTotalTimes()
	var nextOpen, nextClose int64
	if cycleChanged {
		// 周期变更时不能依赖 computeRoundWindow（它读取 state.CycleMinutes，而我们要先注册成功再改），
		// 直接手动计算：下一轮紧接当前轮结束时间，时长为新周期。
		_, curRoundClose := state.GetRoundWindow()
		nextOpen = curRoundClose
		nextClose = curRoundClose + int64(newCycle)*60*1000
		if nextClose > totalClose {
			nextClose = totalClose
		}
	} else {
		nextOpen, nextClose = state.computeRoundWindow(nextRound)
	}
	if nextOpen >= totalClose {
		zaplog.LoggerSugar.Infof("rank periodic: no more rounds logicalKey=%s", logicalKey)
		return
	}

	existCfg := svc.GetConfig()
	nextCfg := existCfg
	nextCfg.OpenTime = nextOpen
	nextCfg.CloseTime = nextClose
	nextCfg.GameEndTime = nextClose
	nextCfg.Scope = RoundScope(nextRound)
	nextCfg.CreateTime = 0

	// BUG1: 注册成功后才推进 state，失败时 state 保持在 currentRound
	if _, err := h.registry.ReplaceRoundService(ctx, state.BizType, logicalKey, nextCfg); err != nil {
		zaplog.LoggerSugar.Errorf("rank periodic: register next round=%d logicalKey=%s err=%v",
			nextRound, logicalKey, err)
		return
	}

	// ReplaceRoundService 成功后才正式更新周期并持久化，避免中间失败留下不一致状态。
	if cycleChanged {
		state.setCycleMinutes(newCycle)
	}
	state.advanceToRound(nextRound)

	// 先同步 meta（含新一轮窗口），再写 curRound：其他节点看到新轮次时窗口已就绪。
	h.setPeriodicMetaInRedis(logicalKey, state)
	// 将新 currentRound 写入 Redis，使其他节点无需等待 syncFromMongo 即可读到最新轮次
	h.setCurRoundInRedis(logicalKey, nextRound)

	if newSvc := h.registry.GetEngineServiceByKey(logicalKey); newSvc != nil {
		svc := newSvc
		// 单点 WarmUp 可丢弃：池满时由后续懒加载兜底，替代原局部 warmupSem（改由全局池统一约束）。
		if err := submitWarmUp(ctx, svc); err != nil {
			zaplog.LoggerSugar.Warnf("rank periodic: warmup submit failed logicalKey=%s: %v", logicalKey, err)
		}
	}

	if h.dao != nil {
		saved := state.ToSavedState()
		setFields, maxFields := saved.ExtraMonotonicFields()
		if err := h.dao.UpdateRankConfigExtraMonotonic(logicalKey, setFields, maxFields); err != nil {
			zaplog.LoggerSugar.Errorf("rank periodic: save state logicalKey=%s: %v", logicalKey, err)
		}
	}
	// 广播推进后的逻辑配置 + 状态：其他节点收到后立即替换落后的本地服务，
	// 不必等 5 分钟一次的 syncFromMongo 或下一轮 30s 的 syncFromRedis。
	if h.registry != nil {
		logicalCfg := engine.Config{
			GameID:    state.GameID,
			BizType:   state.BizType,
			ActID:     state.ActID,
			OpenTime:  totalOpen,
			CloseTime: totalClose,
		}
		h.registry.PublishRankState(logicalKey, logicalCfg, state.ToSavedState().ToExtra())
	}

	zaplog.LoggerSugar.Infof("rank periodic: advanced to round=%d from=%d logicalKey=%s [%d, %d)",
		nextRound, currentRound, logicalKey, nextOpen, nextClose)
}

// setNX 封装分布式锁的 SETNX 获取：rdb 未初始化（单测降级场景）时返回 (false, nil)，
// 由调用方按「未抢到锁」处理，避免空指针 panic。
func (h *Handler) setNX(key string, ttl time.Duration) (bool, error) {
	if h == nil || h.rdb == nil {
		return false, nil
	}
	return h.rdb.SetNX(key, "1", ttl)
}

// submitWarmUp 把 svc.WarmUp 提交到全局协程池；池未初始化或已满/关闭时退化为同步执行，
// 保证单测环境（gpool.Global == nil）和多节点下轮次切换后仍能完成预热。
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

// setSettledTTLForRound 对历史轮次的 Redis 结算快照键设置 TTL（2 周）。
// round 参数为刚刚结算完成的轮次号，由调用方在 advanceToRound 前传入。
func (h *Handler) setSettledTTLForRound(svc *engine.Service, state *PeriodicState, round int32) {
	if h.rdb == nil {
		return
	}
	groups := svc.ListGroups()
	rankCode := FormatRankCode(state.GameID, state.BizType, state.ActID)
	bizId := state.roundBizId(round)
	for _, g := range groups {
		instanceID := commonrank.NewInstanceID(rankCode, bizId, fmt.Sprintf("group_%d", g.GroupID))
		settledKey := rediskeys.GetRankSettledKey(instanceID)
		if _, err := h.rdb.Expire(settledKey, commonrank.SettledCacheTTL); err != nil {
			zaplog.LoggerSugar.Warnf("rank periodic: set TTL key=%s: %v", settledKey, err)
		}
	}
}

// resolveHistoricalRound 解析历史查询的目标轮次：round=0 表示"当前轮"。
// 不依赖内存 PeriodicState，已过期活动（无内存状态）也能工作：
// 依次从 Redis curRound 键、MongoDB 周期元数据、内存 state 解析。
func (h *Handler) resolveHistoricalRound(logicalKey, bizType string, actID, round int32) (int32, error) {
	if round > 0 {
		return round, nil
	}
	if r := h.readCurRoundCached(logicalKey); r > 0 {
		return r, nil
	}
	if h.dao != nil {
		if doc, ok, err := h.dao.LoadRankConfig(logicalKey); err == nil && ok {
			if saved, has := SavedStateFromExtra(doc.Extra); has && saved.CurrentRound > 0 {
				return saved.CurrentRound, nil
			}
		}
	}
	if state := h.GetState(logicalKey); state != nil {
		if r := state.GetCurrentRound(); r > 0 {
			return r, nil
		}
	}
	return 0, fmt.Errorf("cannot resolve current round for %s", logicalKey)
}

// roundBizId 返回第 round 轮的 engine 内部 BizId（与 PeriodicState.roundBizId 一致，但不依赖状态）。
func roundBizId(gameId int32, bizType string, actID, round int32) string {
	return FormatRoundBizId(gameId, bizType, actID, round)
}

// GetHistoricalRoundList 查询历史轮次的排行榜（从 MongoDB/Redis 读取已结算数据）。
func (h *Handler) GetHistoricalRoundList(ctx context.Context, gameId int32, bizType string, actID int32, round int32, userID int64, start, end int64) ([]commonrank.RankMemberSnapshot, *commonrank.RankMemberSnapshot, error) {
	if h.dao == nil {
		return nil, nil, fmt.Errorf("dao not available")
	}
	logicalKey := FormatLogicalKey(gameId, bizType, actID)
	round, err := h.resolveHistoricalRound(logicalKey, bizType, actID, round)
	if err != nil {
		return nil, nil, err
	}
	bizId := roundBizId(gameId, bizType, actID, round)
	rankCode := FormatRankCode(gameId, bizType, actID)

	// 优先从 Redis 查询（结算后 2 周内仍有效），
	// 再降级到 MongoDB，避免因异步写入延迟导致历史查询短暂失败。
	store := engine.NewStore(h.rdb, h.dao, bizId, nil)
	groupID, found, err := store.GetMember(userID)
	if err != nil || !found {
		// member→group 索引（rank_member）读失败或未命中（Redis TTL 过期 / Mongo 异步写未落库 / Redis 短暂不可用）。
		// 已结算分组快照（rank_settled）是权威数据，直接扫描该轮次全部分组定位用户。
		if err != nil {
			zaplog.LoggerSugar.Warnf("rank periodic: get member index err, try settled fallback bizType=%s actID=%d round=%d userID=%d err=%v",
				bizType, actID, round, userID, err)
		}
		groupID, found, err = h.findUserGroupFromSettled(bizId, rankCode, userID)
		if err != nil {
			return nil, nil, fmt.Errorf("get member: %w", err)
		}
		if !found {
			return nil, nil, nil
		}
		zaplog.LoggerSugar.Warnf("rank periodic: historical member index unavailable, recovered from settled bizType=%s actID=%d round=%d userID=%d groupID=%d",
			bizType, actID, round, userID, groupID)
	}
	// 已定位用户分组：命中即刷新成员索引 2 周 TTL。store.GetMember 经 Mongo 回写时现在自带
	// backfill TTL（缺陷 3），此行对"回写"已冗余；保留是因为 Redis 命中路径不回写、也就不会刷新
	// TTL，此行同时承担历史查询反复访问时的滑动续期。此处 store 的 activityEnd 为 nil ⇒
	// backfillTTL 恰为 SettledCacheTTL，与下面的值相同，不会把既有 TTL 削短。
	if h.rdb != nil {
		_, _ = h.rdb.Expire(rediskeys.GetRankMembersKey(bizId), commonrank.SettledCacheTTL)
	}

	instanceID := commonrank.NewInstanceID(rankCode, bizId, fmt.Sprintf("group_%d", groupID))
	snapshots, err := store.LoadGroupSettledCached(instanceID, groupID)
	if err != nil {
		return nil, nil, fmt.Errorf("load settled: %w", err)
	}

	sort.Slice(snapshots, func(i, j int) bool {
		return snapshots[i].Rank < snapshots[j].Rank
	})

	var mySnap *commonrank.RankMemberSnapshot
	for i := range snapshots {
		if snapshots[i].MemberId == userID {
			cp := snapshots[i]
			mySnap = &cp
			break
		}
	}

	if start < 0 {
		start = 0
	}
	total := int64(len(snapshots))
	if end < 0 || end >= total {
		end = total - 1
	}
	if start > end {
		return nil, mySnap, nil
	}
	return snapshots[start : end+1], mySnap, nil
}

// findUserGroupFromSettled 在指定轮次的已结算分组快照中查找用户所在分组。
// 用于 member→group 索引（rank_member）丢失时的兜底：结算快照（rank_settled）是权威数据。
// 顺带将整轮权威数据写回 Redis（warmRoundCacheFromSettled），避免后续历史查询反复打 Mongo。
func (h *Handler) findUserGroupFromSettled(bizId, rankCode string, userID int64) (int32, bool, error) {
	if h.dao == nil {
		return 0, false, nil
	}
	settledByGroup, err := h.dao.LoadAllSettledByBizId(bizId)
	if err != nil {
		return 0, false, fmt.Errorf("load settled by bizId: %w", err)
	}
	h.warmRoundCacheFromSettled(bizId, rankCode, settledByGroup)
	for groupID, snaps := range settledByGroup {
		for _, s := range snaps {
			if s.MemberId == userID {
				return groupID, true, nil
			}
		}
	}
	return 0, false, nil
}

// warmRoundCacheFromSettled 将整轮已结算分组快照写回 Redis（2 周 TTL）：
// rank:settled 缓存各分组快照、rank:members 重建真实玩家分组索引，使后续历史查询直接命中 Redis。
// 仅在一次"全轮结算扫描"（LoadAllSettledByBizId）后调用，把权威数据回写以分担 Mongo 压力。
func (h *Handler) warmRoundCacheFromSettled(bizId, rankCode string, settledByGroup map[int32][]commonrank.RankMemberSnapshot) {
	if h.rdb == nil || len(settledByGroup) == 0 {
		return
	}
	membersKey := rediskeys.GetRankMembersKey(bizId)
	for groupID, snaps := range settledByGroup {
		instanceID := commonrank.NewInstanceID(rankCode, bizId, fmt.Sprintf("group_%d", groupID))
		if len(snaps) > 0 {
			if data, err := json.Marshal(snaps); err == nil {
				if err := h.rdb.SetEX(rediskeys.GetRankSettledKey(instanceID), string(data), commonrank.SettledCacheTTL); err != nil {
					zaplog.LoggerSugar.Warnf("rank periodic: warm settled cache bizId=%s group=%d: %v", bizId, groupID, err)
				}
			}
		}
		for _, s := range snaps {
			if s.MemberId > 0 {
				_, _ = h.rdb.HSet(membersKey, strconv.FormatInt(s.MemberId, 10), strconv.FormatInt(int64(groupID), 10))
			}
		}
	}
	_, _ = h.rdb.Expire(membersKey, commonrank.SettledCacheTTL)
}

// GetHistoricalRewardUsers 查询历史轮次的入榜真实玩家 ID 列表。
func (h *Handler) GetHistoricalRewardUsers(ctx context.Context, gameId int32, bizType string, actID int32, round int32) ([]int64, error) {
	if h.dao == nil {
		return nil, fmt.Errorf("dao not available")
	}
	logicalKey := FormatLogicalKey(gameId, bizType, actID)
	round, err := h.resolveHistoricalRound(logicalKey, bizType, actID, round)
	if err != nil {
		return nil, err
	}
	bizId := roundBizId(gameId, bizType, actID, round)
	rankCode := FormatRankCode(gameId, bizType, actID)
	// Redis 优先、Mongo 兜底回写（2 周 TTL），避免历史查询反复打 Mongo。
	store := engine.NewStore(h.rdb, h.dao, bizId, nil)
	members, err := store.GetAllMembers()
	if err != nil {
		return nil, err
	}
	// 成员索引命中即刷新 2 周 TTL。store.GetAllMembers 经 Mongo 回写时现在自带 backfill TTL
	// （缺陷 3），此行对"回写"已冗余；保留是因为 Redis 命中路径不回写、也就不会刷新 TTL，
	// 此行同时承担历史查询反复访问时的滑动续期。
	if len(members) > 0 && h.rdb != nil {
		_, _ = h.rdb.Expire(rediskeys.GetRankMembersKey(bizId), commonrank.SettledCacheTTL)
	}
	result := make([]int64, 0, len(members))
	for uid := range members {
		if uid > 0 {
			result = append(result, uid)
		}
	}
	// member→group 索引可能丢失，从权威结算快照兜底恢复入榜真实玩家。
	if len(result) == 0 {
		realUsers, err := h.realUsersFromSettled(bizId, rankCode)
		if err != nil {
			return nil, err
		}
		if len(realUsers) > 0 {
			zaplog.LoggerSugar.Warnf("rank periodic: reward users index miss, recovered from settled bizType=%s actID=%d round=%d count=%d",
				bizType, actID, round, len(realUsers))
			return realUsers, nil
		}
	}
	return result, nil
}

// realUsersFromSettled 从某轮次全部已结算分组快照中提取入榜真实玩家 ID（排除负 ID 机器人），
// 并顺带将该轮权威数据写回 Redis（warmRoundCacheFromSettled），避免后续历史查询反复打 Mongo。
func (h *Handler) realUsersFromSettled(bizId, rankCode string) ([]int64, error) {
	if h.dao == nil {
		return nil, nil
	}
	settledByGroup, err := h.dao.LoadAllSettledByBizId(bizId)
	if err != nil {
		return nil, err
	}
	h.warmRoundCacheFromSettled(bizId, rankCode, settledByGroup)
	seen := make(map[int64]struct{})
	result := make([]int64, 0)
	for _, snaps := range settledByGroup {
		for _, s := range snaps {
			if s.MemberId > 0 {
				if _, dup := seen[s.MemberId]; dup {
					continue
				}
				seen[s.MemberId] = struct{}{}
				result = append(result, s.MemberId)
			}
		}
	}
	return result, nil
}

// GetHistoricalClaimStatus 查询历史轮次的奖励领取状态（从 MongoDB 读取）。
func (h *Handler) GetHistoricalClaimStatus(gameId int32, bizType string, actID int32, round int32, userID int64) (claimed bool, claimTime int64, err error) {
	if h.dao == nil {
		return false, 0, fmt.Errorf("dao not available")
	}
	logicalKey := FormatLogicalKey(gameId, bizType, actID)
	round, err = h.resolveHistoricalRound(logicalKey, bizType, actID, round)
	if err != nil {
		return false, 0, err
	}
	bizId := roundBizId(gameId, bizType, actID, round)
	ct, found, err := h.dao.GetClaim(bizId, userID)
	if err != nil {
		return false, 0, err
	}
	return found, ct, nil
}

// ClaimHistoricalReward 为历史轮次记录奖励领取（写入 MongoDB）。
func (h *Handler) ClaimHistoricalReward(gameId int32, bizType string, actID int32, round int32, userID int64) (claimed bool, claimTime int64, err error) {
	if h.dao == nil {
		return false, 0, fmt.Errorf("dao not available")
	}
	logicalKey := FormatLogicalKey(gameId, bizType, actID)
	round, err = h.resolveHistoricalRound(logicalKey, bizType, actID, round)
	if err != nil {
		return false, 0, err
	}
	bizId := roundBizId(gameId, bizType, actID, round)
	isFirst, ct, upsertErr := h.dao.SaveClaimIfNotExists(bizId, userID, time.Now().UnixMilli())
	if upsertErr != nil {
		return false, 0, upsertErr
	}
	return !isFirst, ct, nil
}

// GetRoundInfos 返回周期排行榜的轮次摘要列表（按轮次升序）。
// 仅返回已开始的轮次（1..currentRound），不预先枚举未来轮次。
func (h *Handler) GetRoundInfos(state *PeriodicState) (currentRound int32, rounds []RoundInfo, err error) {
	// BUG3: 原子读取一次，整个函数使用同一快照，避免并发 advance 导致前后不一致
	currentRound = state.GetCurrentRound()

	nowMs := time.Now().UnixMilli()
	_, totalClose := state.GetTotalTimes()
	rounds = make([]RoundInfo, 0, currentRound)
	for r := int32(1); r <= currentRound; r++ {
		open, close := state.computeRoundWindow(r)
		if open >= totalClose {
			break
		}
		settled := r < currentRound || (r == currentRound && close <= nowMs)
		rounds = append(rounds, RoundInfo{
			Round:     r,
			OpenTime:  open,
			CloseTime: close,
			Settled:   settled,
			Current:   r == currentRound,
		})
	}
	return currentRound, rounds, nil
}

// ResolveCurrentRound 优先从 Redis 读取当前轮次，本地值仅作为兜底（Redis 写入可能短暂滞后）。
func (h *Handler) ResolveCurrentRound(state *PeriodicState) int32 {
	if state == nil {
		return 1
	}
	logicalKey := state.StateLogicalKey()
	curRound := h.readCurRoundCached(logicalKey)
	if local := state.GetCurrentRound(); local > curRound {
		curRound = local
	}
	return curRound
}

// GetCurrentRoundInfo 直接返回当前轮次信息，不枚举所有轮次。
// 优先从 Redis 读取 currentRound 以保证多节点一致性；Redis 不可用时降级到本地原子值。
func (h *Handler) GetCurrentRoundInfo(state *PeriodicState) (RoundInfo, error) {
	logicalKey := state.StateLogicalKey()

	curRound := h.readCurRoundCached(logicalKey)
	if local := state.GetCurrentRound(); local > curRound {
		curRound = local // 本地值更新时以本地为准（Redis 写入可能短暂滞后）
	}

	open, close := state.computeRoundWindow(curRound)
	nowMs := time.Now().UnixMilli()
	return RoundInfo{
		Round:     curRound,
		OpenTime:  open,
		CloseTime: close,
		Settled:   close <= nowMs,
		Current:   true,
	}, nil
}

// cycleDurationMs 将分钟数转换为毫秒。
func cycleDurationMs(minutes int32) int64 {
	return int64(minutes) * 60 * 1000
}

// curRoundRedisKey 返回存储周期活动当前轮号的 Redis 键。
// 使用 hash tag {logicalKey} 保证在 Redis Cluster 下与其他该活动的键落在同一 slot。
func curRoundRedisKey(logicalKey string) string {
	return rediskeys.GetRankPeriodicCurRoundKey(logicalKey)
}

// setCurRoundInRedis 将当前轮号写入 Redis，供多节点同步读取。
func (h *Handler) setCurRoundInRedis(logicalKey string, round int32) {
	if h.rdb == nil {
		return
	}
	if err := h.rdb.Set(curRoundRedisKey(logicalKey), strconv.FormatInt(int64(round), 10)); err != nil {
		zaplog.LoggerSugar.Warnf("rank periodic: set cur_round redis key logicalKey=%s: %v", logicalKey, err)
	}
	h.invalidateCurRoundCache(logicalKey)
}

// readCurRoundCached 是 RPC 读路径使用的当前轮号读取：短 TTL 内复用本地缓存（P3）。
func (h *Handler) readCurRoundCached(logicalKey string) int32 {
	if h.rdb == nil {
		return 0
	}
	now := time.Now()
	h.curRoundCacheMu.Lock()
	if e, ok := h.curRoundCache[logicalKey]; ok && now.Before(e.expiry) {
		h.curRoundCacheMu.Unlock()
		return e.round
	}
	h.curRoundCacheMu.Unlock()

	round := h.readCurRoundFromRedis(logicalKey)
	h.curRoundCacheMu.Lock()
	if h.curRoundCache == nil {
		h.curRoundCache = make(map[string]curRoundCacheEntry)
	}
	h.curRoundCache[logicalKey] = curRoundCacheEntry{round: round, expiry: now.Add(curRoundCacheTTL)}
	h.curRoundCacheMu.Unlock()
	return round
}

// invalidateCurRoundCache 清除指定 logicalKey 的当前轮号缓存。
func (h *Handler) invalidateCurRoundCache(logicalKey string) {
	h.curRoundCacheMu.Lock()
	delete(h.curRoundCache, logicalKey)
	h.curRoundCacheMu.Unlock()
}

// readCurRoundFromRedis 从 Redis 读取当前轮号；失败或不存在时返回 0。
func (h *Handler) readCurRoundFromRedis(logicalKey string) int32 {
	if h.rdb == nil {
		return 0
	}
	val, err := h.rdb.Get(curRoundRedisKey(logicalKey))
	if err != nil || val == "" {
		return 0
	}
	n, err := strconv.ParseInt(val, 10, 32)
	if err != nil {
		return 0
	}
	return int32(n)
}

// CleanupHistoricalRounds 在启动恢复时清理已结算轮次（< CurrentRound）的 Redis 热数据。
// 采用批量渐进：每次最多清理 100 轮，更新 lastCleanedRound，避免启动期全量遍历阻塞主流程。
// 幂等操作，可重复执行。
func (h *Handler) CleanupHistoricalRounds(state *PeriodicState) {
	curRound := state.GetCurrentRound()
	if curRound <= 1 {
		return
	}
	const batchSize = 100
	start := state.GetLastCleanedRound() + 1
	if start < 1 {
		start = 1
	}
	end := start + batchSize
	if end > curRound {
		end = curRound
	}
	if start >= end {
		return
	}
	for r := start; r < end; r++ {
		bizId := state.roundBizId(r)
		store := engine.NewStore(h.rdb, h.dao, bizId, nil)
		store.CleanupLiveData(nil)
	}
	state.setLastCleanedRound(end - 1)
	zaplog.LoggerSugar.Infof("rank periodic: cleaned historical rounds %d-%d, logicalKey=%s, curRound=%d",
		start, end-1, state.StateLogicalKey(), curRound)
}

// periodicMetaRedisKey 返回存储周期活动元数据的 Redis 键。
func periodicMetaRedisKey(logicalKey string) string {
	return rediskeys.GetRankPeriodicMetaKey(logicalKey)
}

// GetCurRoundFromRedis 导出 readCurRoundFromRedis，供 manager 在恢复时调用。
func (h *Handler) GetCurRoundFromRedis(logicalKey string) int32 {
	return h.readCurRoundFromRedis(logicalKey)
}

// setPeriodicMetaInRedis 将周期活动元数据同步写入 Redis。
// 格式："TotalOpenTime,TotalCloseTime,CycleMinutes,BaseCycleMinutes,RoundOpenTime,RoundCloseTime"
// 供重启后 MongoDB 不可用时降级恢复。后三个字段为 v2 新增，使降级路径能准确恢复当前轮窗口。
func (h *Handler) setPeriodicMetaInRedis(logicalKey string, state *PeriodicState) {
	if h.rdb == nil {
		return
	}
	cycleMinutes, roundOpen, roundClose := state.SnapshotWindow()
	totalOpen, totalClose := state.GetTotalTimes()
	val := fmt.Sprintf("%d,%d,%d,%d,%d,%d", totalOpen, totalClose, cycleMinutes, state.BaseCycleMinutes, roundOpen, roundClose)
	if err := h.rdb.Set(periodicMetaRedisKey(logicalKey), val); err != nil {
		zaplog.LoggerSugar.Warnf("rank periodic: set periodic_meta redis key logicalKey=%s: %v", logicalKey, err)
	}
	h.metaCacheMu.Lock()
	delete(h.metaCache, logicalKey)
	h.metaCacheMu.Unlock()
}

// InvalidateMetaCache 清除指定 logicalKey 的周期元数据本地缓存（收到其他节点广播时调用）。
func (h *Handler) InvalidateMetaCache(logicalKey string) {
	h.metaCacheMu.Lock()
	delete(h.metaCache, logicalKey)
	h.metaCacheMu.Unlock()
}

// SyncMeta 把本地 state 的最新总时间/当前轮窗口写回 Redis meta，并失效本地 meta 缓存。
// 供 GM 更新配置（UpdateService）等不经过 advanceRound 的状态变更路径调用。
func (h *Handler) SyncMeta(logicalKey string) {
	state := h.GetState(logicalKey)
	if state == nil {
		return
	}
	h.setPeriodicMetaInRedis(logicalKey, state)
}

// GetPeriodicMetaFromRedis 从 Redis 读取周期活动元数据；不存在或解析失败时返回 (PeriodicMeta{}, false)。
// 只接受 6 字段格式（TotalOpenTime,TotalCloseTime,CycleMinutes,BaseCycleMinutes,RoundOpenTime,RoundCloseTime）；
// 旧版 3/4 字段格式的兼容已删除（生产无旧格式数据）。
func (h *Handler) GetPeriodicMetaFromRedis(logicalKey string) (PeriodicMeta, bool) {
	if h.rdb == nil {
		return PeriodicMeta{}, false
	}
	val, err := h.rdb.Get(periodicMetaRedisKey(logicalKey))
	if err != nil || val == "" {
		return PeriodicMeta{}, false
	}
	parts := strings.Split(val, ",")
	if len(parts) != 6 {
		return PeriodicMeta{}, false
	}
	totalOpen, err1 := strconv.ParseInt(parts[0], 10, 64)
	totalClose, err2 := strconv.ParseInt(parts[1], 10, 64)
	cycleMin, err3 := strconv.ParseInt(parts[2], 10, 32)
	baseCycleMin, err4 := strconv.ParseInt(parts[3], 10, 32)
	roundOpen, err5 := strconv.ParseInt(parts[4], 10, 64)
	roundClose, err6 := strconv.ParseInt(parts[5], 10, 64)
	if err1 != nil || err2 != nil || err3 != nil || err4 != nil || err5 != nil || err6 != nil {
		return PeriodicMeta{}, false
	}
	return PeriodicMeta{
		TotalOpenTime:    totalOpen,
		TotalCloseTime:   totalClose,
		CycleMinutes:     int32(cycleMin),
		BaseCycleMinutes: int32(baseCycleMin),
		RoundOpenTime:    roundOpen,
		RoundCloseTime:   roundClose,
	}, true
}
