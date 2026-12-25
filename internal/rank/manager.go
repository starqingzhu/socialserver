package rankservice

import (
	"context"
	"fmt"
	"sync"
	"time"

	"common/gameid"
	commonrank "common/rank"
	rediskeys "common/redis"
	"golib/gpool"
	goredis "golib/redis"
	"golib/zaplog"
	"socialserver/internal/rank/engine"
	"socialserver/internal/rank/once"
	"socialserver/internal/rank/periodic"
)

const (
	syncInterval   = 30 * time.Second
	tickInterval   = time.Second
	memberIndexTTL = 7 * 24 * time.Hour
	coldDataTTL    = commonrank.ColdDataTTL

	// mongoFullSyncInterval 是 syncFromMongo 全量同步（每个游戏库一次全表 Find）的兜底周期。
	// 活动创建/删除已有 pub/sub 广播实时同步，30s 的 syncFromRedis 也只做 O(活跃服务数) 的
	// SMEMBERS——唯有 syncFromMongo 随活动数量线性变重，因此拉长到 5 分钟，只作广播丢失时的兜底。
	mongoFullSyncInterval = 5 * time.Minute

	// tickSubmitTimeout 是 tickServices 向协程池提交单个 Service Tick 任务的最长等待时间。
	// tickLoop 运行在 time.Ticker 上（容量为 1 的 channel），若入队阻塞超过一个 tickInterval，
	// 后续 tick 会被静默丢弃；必须远小于 tickInterval 才能保证 tickLoop 及时回到 select 循环
	// （docs/rank_optimization.md 待办 F）。超时后跳过该 Service 本轮 tick，下一轮 tick 幂等补上。
	tickSubmitTimeout = 200 * time.Millisecond
)

type Manager struct {
	mu              sync.RWMutex
	wg              sync.WaitGroup
	rdb             *goredis.Redis
	dao             *engine.DAO
	rankService     commonrank.Service
	memberIndex     *MemberIndex
	services        map[string]RankBizService
	engineServices  map[string]*engine.Service
	periodicHandler *periodic.Handler
	stopCh          chan struct{}
}

var globalManager *Manager

func InitGlobalManager(rdb *goredis.Redis, dbName string) error {
	if rdb == nil {
		return fmt.Errorf("rank: redis client is required")
	}
	dao := engine.NewDAO(dbName)
	rs := commonrank.NewRedisService(rdb)
	manager := &Manager{
		rdb:            rdb,
		dao:            dao,
		rankService:    rs,
		memberIndex:    NewMemberIndex(rdb, memberIndexTTL),
		services:       make(map[string]RankBizService),
		engineServices: make(map[string]*engine.Service),
		stopCh:         make(chan struct{}),
	}
	// 必须在建好 manager 之后立刻注入：rank:def 一旦到期，RedisService 内部（BatchUpsertScore /
	// loadMembersWithDef 直接调 GetRank）会零 IO 重建，进程外的装饰器拦不住这条热路径（缺陷 1）。
	rs.SetRankDefProvider(manager.rankDefFromMemory)
	manager.periodicHandler = periodic.NewHandler(rdb, dao, manager)
	// 注入动态周期读取器：配置文件变更后，下一期自动生效。
	// 使用活动自身的 gameId 读取对应游戏的配置，避免多游戏迁移后 gameId=0 的公共配置失效。
	manager.periodicHandler.SetCycleProvider(func(gameId int32, bizType string) (int32, bool) {
		_, cm, err := LoadRankTypeAndCycle(gameid.GameId(gameId), BizType(bizType))
		if err != nil {
			return 0, false
		}
		return cm, true
	})
	globalManager = manager
	zaplog.LoggerSugar.Infof("rank global manager initialized")
	return nil
}

// Start 在注入所有外部配置（如 SetDBResolver）后执行首次数据同步并启动后台循环。
// 必须在 InitGlobalManager 之后、接收流量之前调用，防止 dbResolver 尚未生效时就把
// 默认库中的旧配置误恢复到内存，并在 warmUp backfill 路径中把数据写入错误的数据库。
func (m *Manager) Start() {
	t0 := time.Now()
	if m.dao != nil {
		m.syncFromMongo(context.Background())
	}
	zaplog.LoggerSugar.Infof("rank: syncFromMongo cost %v", time.Since(t0))

	t1 := time.Now()
	m.syncFromRedis(context.Background())
	zaplog.LoggerSugar.Infof("rank: syncFromRedis cost %v", time.Since(t1))

	t2 := time.Now()
	m.warmUpAllServices(context.Background())
	zaplog.LoggerSugar.Infof("rank: warmUpAllServices cost %v", time.Since(t2))

	m.startBackground()
}

func GetGlobalManager() *Manager {
	return globalManager
}

// SetDBResolver 注入 MongoDB 按 gameId 路由的数据库名解析器。
func (m *Manager) SetDBResolver(resolver func(gameId int32) string) {
	if m != nil && m.dao != nil {
		m.dao.SetDBResolver(resolver)
	}
}

// EnsureIndexesForGames 为指定游戏列表的数据库创建排行榜索引。
// 只有已注册的游戏才初始化对应库，避免在全局默认库中创建业务集合。
func (m *Manager) EnsureIndexesForGames(gameIds []int32) {
	if m.dao == nil || len(gameIds) == 0 {
		return
	}
	for _, gid := range gameIds {
		dbName := m.dao.DbNameForGameId(gid)
		m.dao.EnsureIndexes(dbName)
		zaplog.LoggerSugar.Infof("rank: ensured indexes for gameId=%d db=%s", gid, dbName)
	}
}

func (m *Manager) Close() {
	if m == nil {
		return
	}
	close(m.stopCh)
	m.wg.Wait() // 等所有后台 goroutine 退出，再关闭 Redis/MongoDB
	m.periodicHandler.Clear()
	m.mu.Lock()
	defer m.mu.Unlock()
	m.services = make(map[string]RankBizService)
	m.engineServices = make(map[string]*engine.Service)
	zaplog.LoggerSugar.Infof("rank global manager closed")
}

func (m *Manager) startBackground() {
	m.wg.Add(5)
	go func() { defer m.wg.Done(); m.tickLoop() }()
	go func() { defer m.wg.Done(); m.syncLoop() }()
	go func() { defer m.wg.Done(); m.subscribeDeleteEvents() }()
	go func() { defer m.wg.Done(); m.subscribeCreateEvents() }()
	go func() { defer m.wg.Done(); m.subscribeMemberDeleteEvents() }()
}

func (m *Manager) tickLoop() {
	ticker := time.NewTicker(tickInterval)
	defer ticker.Stop()
	for {
		select {
		case <-m.stopCh:
			return
		case now := <-ticker.C:
			m.tickServices(context.Background(), now.UnixMilli())
		}
	}
}

func (m *Manager) syncLoop() {
	ticker := time.NewTicker(syncInterval)
	defer ticker.Stop()
	mongoCountdown := 0 // 到 0 时执行一次 syncFromMongo，之后重置为 mongoFullSyncInterval / syncInterval
	for {
		select {
		case <-m.stopCh:
			return
		case <-ticker.C:
			ctx := context.Background()
			if mongoCountdown <= 0 {
				m.syncFromMongo(ctx)
				mongoCountdown = int(mongoFullSyncInterval / syncInterval)
			} else {
				mongoCountdown--
			}
			m.syncFromRedis(ctx)
			m.warmUpAllServices(ctx)
			m.refreshServiceConfigs()
		}
	}
}

// refreshServiceConfigs 定期将最新的文件配置（RankBase / RobotRank / RobotName）
// 刷到运行中的 engine.Service，使配置热加载对存量活动生效。
func (m *Manager) refreshServiceConfigs() {
	svcs := m.snapshotServices()
	if len(svcs) == 0 {
		return
	}
	refreshed := 0
	for _, svc := range svcs {
		if svc == nil {
			continue
		}
		cfg := svc.GetConfig()
		if cfg.BizType == "" {
			continue
		}
		var updateCfg engine.Config
		if err := FillConfigFromFiles(gameid.GameId(cfg.GameID), BizType(cfg.BizType), &updateCfg); err != nil {
			continue
		}
		// UpdateConfig 内部过滤零值，只更新非零字段；
		// 时间字段（OpenTime/CloseTime/GameEndTime）来自 MongoDB，此处为 0 不会覆盖。
		svc.UpdateConfig(updateCfg)
		refreshed++
	}
	if refreshed > 0 {
		zaplog.LoggerSugar.Infof("rank: refreshed file configs for %d services", refreshed)
	}
}

// tickServices 通过全局协程池并发执行所有 Service 的 Tick（见 docs/rank_optimization.md 第 04 条）。
// 提交入队用带超时的 SubmitWaitTimeout（而非无界 SubmitWait）：tickLoop 运行在 time.Ticker 上，
// 池满时无界阻塞会让 tickLoop 的消费 goroutine 错过下一次 tick（ticker channel 容量为 1，静默丢弃），
// 见待办 F。超时只影响"入队等待"，已入队任务仍用原始 ctx 执行完整 Tick，不会被提前取消。
func (m *Manager) tickServices(ctx context.Context, now int64) {
	m.mu.RLock()
	svcs := make([]RankBizService, 0, len(m.services))
	for _, svc := range m.services {
		svcs = append(svcs, svc)
	}
	m.mu.RUnlock()
	if len(svcs) == 0 {
		m.tickPeriodicActivities(ctx, now)
		return
	}

	var wg sync.WaitGroup
	submitted := 0
	for _, svc := range svcs {
		s := svc
		// 廉价前置过滤（NeedsTick 只读原子值）：已结算完毕、无机器人且未到期中的
		// 服务不再每秒提交进协程池——池提交、goroutine 调度和 Tick 里的抢锁
		// 在稳态下全部省掉。
		if !s.NeedsTick(now) {
			continue
		}
		submitted++
		wg.Add(1)
		if err := gpool.Global.SubmitWaitTimeout(ctx, func() {
			defer wg.Done()
			if err := s.Tick(ctx, now); err != nil {
				zaplog.LoggerSugar.Warnf("rank: tick service error: %v", err)
			}
		}, tickSubmitTimeout); err != nil {
			wg.Done() // 提交失败/超时必须配平，否则 wg.Wait() 永久阻塞
			zaplog.LoggerSugar.Warnf("rank: tick submit skipped (pool busy), will retry next tick: %v", err)
		}
	}
	if submitted > 0 {
		wg.Wait()
	}

	m.tickPeriodicActivities(ctx, now) // 仍在全部 Tick 完成后执行
}

// newBizServiceWrapper 为周期排行榜创建业务服务适配器。
// 所有周期排行榜类型（balloon、egg、camper_competition 等）共用同一个通用实现。
func newBizServiceWrapper(bizType BizType, svc *engine.Service) RankBizService {
	return once.NewBizService(string(bizType), svc)
}

// rankDefFor 是 rank:def 的**唯一构造器**：注册路径与恢复路径共用同一份（缺陷 1）。
//
// 之所以必须收敛成一个函数：`RankConfigDoc.Config`（engine.Config）不含 RankName / ScoreOrder /
// TieBreakPolicy / MaxQuerySize 这四个字段，Redis 的 rank:def 是它们的唯一住所，恢复无法从
// MongoDB 无损重建。把 6 个注册点收敛到这里之后，恢复写入与注册写入的 json.Marshal 输入逐字节
// 相同 ⇒ 输出逐字节相同：恢复是无损的，而且不可能随代码演进与注册路径漂移。
//
// 新增注册点时不要内联 commonrank.Rank 字面量，一律走这里。
func rankDefFor(bizType BizType, cfg engine.Config) commonrank.Rank {
	return commonrank.Rank{
		RankCode:       cfg.RankCode,
		RankName:       periodic.FormatRankName(cfg.GameID, string(bizType), cfg.ActID),
		ScoreOrder:     commonrank.ScoreOrderDesc,
		TieBreakPolicy: commonrank.TieBreakPolicyFirstEnter,
		CreateTime:     cfg.OpenTime,
		UpdateTime:     cfg.OpenTime,
	}
}

// rankDefFromMemory 是 rank:def 到期后的恢复数据源（缺陷 1）：按 rankCode 在内存中已注册的
// engine.Service 里取那份构造期捕获的原始定义（WithRankDef），零 IO 写回。
//
// 直接扫 engineServices、不另建 rankCode → Service 映射：服务被删除时 engineServices 一并删除，
// provider 立刻查不到，不会把 GM 已删除的定义**复活**；另建一份映射就必须在所有删除路径上手工
// 同步，漏一处就是一个删不掉的定义。本函数只在 rank:def 未命中时被调用，线性扫描的代价无关紧要。
func (m *Manager) rankDefFromMemory(rankCode string) (commonrank.Rank, bool) {
	m.mu.RLock()
	defer m.mu.RUnlock()
	for _, svc := range m.engineServices {
		if svc == nil {
			continue
		}
		if def := svc.RankDef(); def.RankCode == rankCode {
			return def, true
		}
	}
	return commonrank.Rank{}, false
}

// snapshotServices 在锁内取一份 engineServices 的切片快照，供调用方在锁外遍历。
//
// 存在的理由（待办 C）：engine.Service 的多数取值器都带 IO（GroupCount/MemberCount 会读
// Redis，GetMemberRank 更是一次成员查询），持着 m.mu 去调它们会让整个注册表的读写
// ——包括热路径上的 Tick/GetEngineService——排队等在这些 IO 后面。
// 快照是浅拷贝：Service 指针本身是并发安全的，锁只保护 map 结构。
func (m *Manager) snapshotServices() []*engine.Service {
	m.mu.RLock()
	defer m.mu.RUnlock()
	svcs := make([]*engine.Service, 0, len(m.engineServices))
	for _, svc := range m.engineServices {
		svcs = append(svcs, svc)
	}
	return svcs
}

func (m *Manager) registerEngine(ctx context.Context, gameId int32, bizType BizType, cfg engine.Config) (*engine.Service, error) {
	cfg.GameID = gameId
	if cfg.RankCode == "" {
		cfg.RankCode = periodic.FormatRankCode(gameId, string(bizType), cfg.ActID)
	}

	key := NewGameBizKey(gameId, bizType, cfg.ActID).String()

	// 快速路径：已存在则直接返回，不进任何 IO。
	m.mu.RLock()
	existing, ok := m.engineServices[key]
	m.mu.RUnlock()
	if ok {
		return existing, nil
	}

	if cfg.CreateTime == 0 {
		cfg.CreateTime = time.Now().UnixMilli()
	}

	// Redis 与 Mongo 的 IO 全部放在锁外（待办 C）。这里必然可能做重复工作
	// （两个节点/两个协程同时走到这里会各造一份 Service），但构造本身无副作用：
	// 真正的注册是 insertService 的二次检查，输的一方返回赢家插入的那个实例。
	service, err := m.buildService(ctx, bizType, cfg)
	if err != nil {
		return nil, err
	}

	stored, inserted := m.insertService(key, bizType, service)
	if inserted && m.dao != nil {
		if err := m.dao.SaveRankConfig(key, cfg); err != nil {
			zaplog.LoggerSugar.Errorf("rank: persist rank config %s to mongodb failed: %v", key, err)
		}
	}
	return stored, nil
}

// buildService 是 engine.Service 的**唯一构造出口**：rank:def 注册、onMemberJoin 闭包、
// NewService options 只在这里写一遍。所有注册路径（GM 注册、周期轮次、syncFromMongo、
// syncFromRedis、创建广播）共用，杜绝某条路径漏掉 WithRankDef / 漏写 onMemberJoin 之类的漂移
// （rankDefFor 收敛的是 def 构造，本函数收敛的是整个服务装配流程）。
//
// onMemberJoin 闭包捕获局部副本而非 cfg 字段：cfg 是值参但调用方可能在构造后改写它。
func (m *Manager) buildService(ctx context.Context, bizType BizType, cfg engine.Config) (*engine.Service, error) {
	gameId := cfg.GameID
	actID := cfg.ActID
	def := rankDefFor(bizType, cfg)
	if err := m.rankService.RegisterRank(ctx, def); err != nil {
		return nil, err
	}
	onMemberJoin := func(userID int64, groupID int32) {
		m.memberIndex.Track(gameId, userID, MemberEntry{
			BizType: bizType,
			ActID:   actID,
			GroupID: groupID,
		})
	}
	return engine.NewService(m.rankService, cfg, m.rdb, m.dao,
		engine.WithOnMemberJoin(onMemberJoin), engine.WithRankDef(def))
}

// insertService 把 svc 注册到 services / engineServices 两张表。
// 写锁内二次检查：已存在时返回既有实例与 inserted=false（调用方必须丢弃自己造的副本，
// 两个调用方各自持有一份 Service 会让内存状态从此分叉）；成功插入返回 svc 与 inserted=true。
func (m *Manager) insertService(key string, bizType BizType, svc *engine.Service) (stored *engine.Service, inserted bool) {
	m.mu.Lock()
	defer m.mu.Unlock()
	if existing, ok := m.engineServices[key]; ok {
		return existing, false
	}
	m.services[key] = newBizServiceWrapper(bizType, svc)
	m.engineServices[key] = svc
	return svc, true
}

// forceInsertService 无条件用 svc 覆盖 key 指向的服务（不做存在检查）。
// 仅供轮次推进使用：必须把 logicalKey 重定向到新一轮的 engine.Service。
func (m *Manager) forceInsertService(key string, bizType BizType, svc *engine.Service) {
	m.mu.Lock()
	defer m.mu.Unlock()
	m.services[key] = newBizServiceWrapper(bizType, svc)
	m.engineServices[key] = svc
}

// IsRankTrulyNotFound 判断排行榜是否确实不存在（而非仅从 Redis/MongoDB 未加载到内存）。
func (m *Manager) IsRankTrulyNotFound(gameId int32, bizType BizType, actID int32) bool {
	if m == nil {
		return false
	}

	// 内存中存在活跃服务或周期状态
	if m.GetEngineService(gameId, bizType, actID) != nil {
		return false
	}
	if m.GetPeriodicState(gameId, bizType, actID) != nil {
		return false
	}

	// MongoDB 中存在配置文档（无论一次性还是周期活动）
	if m.dao != nil {
		key := NewGameBizKey(gameId, bizType, actID).String()
		if _, exists, err := m.dao.LoadRankConfig(key); err == nil && exists {
			return false
		}
	}

	return true
}

// GetService 返回指定业务类型和活动ID的通用服务接口。
func (m *Manager) GetService(gameId int32, bizType BizType, actID int32) RankBizService {
	if m == nil {
		return nil
	}
	m.mu.RLock()
	defer m.mu.RUnlock()
	return m.services[NewGameBizKey(gameId, bizType, actID).String()]
}

// GetEngineService 返回底层引擎服务，供 handler 直接调用排行榜操作。
func (m *Manager) GetEngineService(gameId int32, bizType BizType, actID int32) *engine.Service {
	if m == nil {
		return nil
	}
	m.mu.RLock()
	defer m.mu.RUnlock()
	return m.engineServices[NewGameBizKey(gameId, bizType, actID).String()]
}

// Register 按业务类型注册排行榜服务，自动从配置文件加载参数。
func (m *Manager) Register(ctx context.Context, gameId int32, bizType BizType, cfg engine.Config) error {
	if err := ValidateBizType(gameid.GameId(gameId), bizType); err != nil {
		return err
	}
	cfg.BizType = string(bizType)
	cfg.GameID = gameId
	if err := FillConfigFromFiles(gameid.GameId(gameId), bizType, &cfg); err != nil {
		return err
	}

	rankType, cycleMinutes, err := LoadRankTypeAndCycle(gameid.GameId(gameId), bizType)
	if err != nil {
		return err
	}

	key := NewGameBizKey(gameId, bizType, cfg.ActID).String()

	if rankType == RankTypePeriodic {
		if err := m.periodicHandler.Register(ctx, string(bizType), key, cfg, cycleMinutes); err != nil {
			return err
		}
		var ps *engine.PeriodicSavedState
		if state := m.periodicHandler.GetState(key); state != nil {
			saved := state.ToSavedState()
			ps = &saved
		}
		m.publishRankCreate(key, cfg, ps)
		return nil
	}

	_, err = m.registerEngine(ctx, gameId, bizType, cfg)
	if err != nil {
		return err
	}
	m.publishRankCreate(key, cfg, nil)
	return nil
}

// UpdateService 按业务类型更新排行榜配置。
func (m *Manager) UpdateService(gameId int32, bizType BizType, actID int32, cfg engine.Config) error {
	if m == nil {
		return fmt.Errorf("rank manager is nil")
	}
	key := NewGameBizKey(gameId, bizType, actID).String()
	m.mu.RLock()
	svc, ok := m.engineServices[key]
	m.mu.RUnlock()
	if !ok {
		return fmt.Errorf("service not found: %s", key)
	}

	svc.UpdateConfig(cfg)
	updated := svc.GetConfig()

	if m.dao != nil {
		if err := m.dao.SaveRankConfig(key, updated); err != nil {
			zaplog.LoggerSugar.Errorf("rank: persist rank config %s to mongodb failed: %v", key, err)
		}
	}
	return nil
}

// RemoveService 按业务类型移除排行榜服务并清理所有相关持久化数据。
func (m *Manager) RemoveService(gameId int32, bizType BizType, actID int32) error {
	if m == nil {
		return fmt.Errorf("rank manager is nil")
	}
	key := NewGameBizKey(gameId, bizType, actID).String()

	m.mu.Lock()
	svc, ok := m.engineServices[key]
	if ok {
		delete(m.services, key)
		delete(m.engineServices, key)
	}
	m.mu.Unlock()

	m.periodicHandler.RemoveState(key)

	if ok {
		m.cleanupServiceData(svc, bizType, actID)
	} else {
		m.forceCleanupOrphan(context.Background(), gameId, bizType, actID)
	}

	if m.dao != nil {
		m.dao.DeleteRankConfig(key)
	}

	if m.rdb != nil {
		if _, err := m.rdb.Publish(rediskeys.RankDeleteChannel, key); err != nil {
			zaplog.LoggerSugar.Warnf("rank: publish delete event bizKey=%s: %v", key, err)
		}
	}
	return nil
}

// cleanupServiceData 按固定顺序清理一个服务的全部痕迹（成员索引 + Redis/MongoDB）。
// 顺序不可调换：RemoveUserEntries 依赖 rank:members 仍存在，必须先于 svc.Cleanup()
// （其内部 CleanupAll 会 Del 掉 rank:members），否则索引清理静默失效。
func (m *Manager) cleanupServiceData(svc *engine.Service, bizType BizType, actID int32) {
	gameId := svc.GetConfig().GameID
	switch members, err := svc.GetAllMembers(); {
	case err != nil:
		zaplog.LoggerSugar.Warnf("rank: get members for index cleanup bizType=%s actID=%d: %v (索引由 7 天 TTL 兜底)", bizType, actID, err)
	case len(members) > 0:
		m.memberIndex.RemoveUserEntries(gameId, bizType, actID, members)
	}
	svc.Cleanup()
}

// forceCleanupOrphan 清理不在内存中的排行榜服务的所有持久化数据（Redis + MongoDB）。
func (m *Manager) forceCleanupOrphan(ctx context.Context, gameId int32, bizType BizType, actID int32) {
	bizId := periodic.FormatBizId(gameId, string(bizType), actID)
	rankCode := periodic.FormatRankCode(gameId, string(bizType), actID)

	store := engine.NewStore(m.rdb, m.dao, bizId, nil)

	if members, err := store.GetAllMembers(); err == nil && len(members) > 0 {
		m.memberIndex.RemoveUserEntries(gameId, bizType, actID, members)
	}

	groups, _ := store.LoadGroups()
	store.CleanupAll(groups)

	for _, g := range groups {
		if g == nil {
			continue
		}
		instanceID := commonrank.NewInstanceID(rankCode, bizId, fmt.Sprintf("group_%d", g.GroupID))
		if err := m.rankService.DeleteInstance(ctx, instanceID); err != nil {
			zaplog.LoggerSugar.Warnf("rank: forceCleanup delete rank instance %s: %v", instanceID, err)
		}
	}
	if err := m.rankService.DeleteRankDef(ctx, rankCode); err != nil {
		zaplog.LoggerSugar.Warnf("rank: forceCleanup delete rank def %s: %v", rankCode, err)
	}
}

// ServiceInfo 包含排行榜服务的摘要信息。
type ServiceInfo struct {
	BizType     BizType
	ActID       int32
	Config      engine.Config
	Settled     bool
	GroupCount  int32
	MemberCount int32
	CreateTime  int64
}

// ListServices 返回已注册的排行榜服务摘要，可按 bizType 过滤（空=全部）。
// gameId=0 时返回所有游戏的服务（backward compatible）；非零时只返回指定游戏的服务。
//
// 遍历必须在锁外（待办 C）：IsSettled/GroupCount/MemberCount 各自带 IO
// （GroupCount/MemberCount 会走 Redis），持锁调用会让注册表整体被一个慢节点堵住。
func (m *Manager) ListServices(gameId int32, filterBizType BizType) []ServiceInfo {
	if m == nil {
		return nil
	}
	svcs := m.snapshotServices()
	result := make([]ServiceInfo, 0, len(svcs))
	for _, svc := range svcs {
		if svc == nil {
			continue
		}
		cfg := svc.GetConfig()
		if gameId != 0 && cfg.GameID != 0 && cfg.GameID != gameId {
			continue
		}
		bizType := BizType(cfg.BizType)
		if filterBizType != "" && bizType != filterBizType {
			continue
		}
		result = append(result, ServiceInfo{
			BizType:     bizType,
			ActID:       cfg.ActID,
			Config:      cfg,
			Settled:     svc.IsSettled(),
			GroupCount:  svc.GroupCount(),
			MemberCount: svc.MemberCount(),
			CreateTime:  cfg.CreateTime,
		})
	}
	return result
}

// GetMemberEntries 返回用户在指定游戏参与的所有排行榜记录。
// gameId=0 表示查询所有游戏（GM 接口兼容）。
// Redis 索引键带 TTL，过期后首次查询会从内存中的 engine service 重建。
func (m *Manager) GetMemberEntries(gameId int32, userID int64) []MemberEntry {
	if m == nil {
		return nil
	}
	if entries := m.memberIndex.Lookup(gameId, userID); len(entries) > 0 {
		return entries
	}
	return m.rebuildMemberIndex(gameId, userID)
}

// rebuildMemberIndex 扫描所有已加载的 engine service，重建指定用户的成员索引。
// gameId=0 时扫描所有游戏；否则只扫描指定游戏。
// engine.Service 的 memberGroup 常驻内存（WarmUp 时加载一次），不产生 Redis/MongoDB 访问。
func (m *Manager) rebuildMemberIndex(gameId int32, userID int64) []MemberEntry {
	svcs := m.snapshotServices()

	var entries []MemberEntry
	for _, svc := range svcs {
		if svc == nil {
			continue
		}
		cfg := svc.GetConfig()
		if gameId != 0 && cfg.GameID != gameId {
			continue
		}
		groupID, ok := svc.GetMemberGroupID(userID)
		if !ok {
			continue
		}
		entry := MemberEntry{
			BizType: BizType(cfg.BizType),
			ActID:   cfg.ActID,
			GroupID: groupID,
		}
		m.memberIndex.Track(cfg.GameID, userID, entry)
		entries = append(entries, entry)
	}
	return entries
}

// GetMemberRankEntries 返回用户在所有排行榜中的名次快照（GM 查询用）。
//
// 查表与 IO 分离（待办 C）：先在读锁内把「每个 entry 对应的服务」取出来，
// 再在锁外逐个查名次。此前 svc.GetMemberRank 是持着 m.mu.RLock 做的，
// 一个用户的 GM 查询会把 N 个服务的 Redis 往返全压在注册表的读锁上，
// 而 UpsertScore 之外的写路径（注册/删除服务）都在等这把锁。
func (m *Manager) GetMemberRankEntries(ctx context.Context, gameId int32, userID int64) ([]MemberRankEntry, error) {
	if m == nil {
		return nil, nil
	}
	entries := m.GetMemberEntries(gameId, userID)
	if len(entries) == 0 {
		return nil, nil
	}

	type entryService struct {
		key string
		svc RankBizService
	}
	lookups := make([]entryService, 0, len(entries))
	m.mu.RLock()
	for _, entry := range entries {
		key := NewGameBizKey(gameId, entry.BizType, entry.ActID).String()
		lookups = append(lookups, entryService{key: key, svc: m.services[key]})
	}
	m.mu.RUnlock()

	// 逐个查询是 N ×（2~4 次 Redis 往返）的串行延迟（重度玩家 × 多榜单时 GM 查询可达秒级）。
	// 并发化：无服务的 entry 直接占位，有服务的提交全局协程池，池满退化为同步执行。
	// gpool.Global 为 nil（单测环境未初始化协程池）时整体退化为顺序查询。
	type lookupResult struct {
		snapshot *commonrank.RankMemberSnapshot
		err      error
	}
	results := make([]lookupResult, len(lookups))
	var wg sync.WaitGroup
	for i, lk := range lookups {
		if lk.svc == nil {
			continue
		}
		if gpool.Global == nil {
			snap, _, err := lk.svc.GetMemberRank(ctx, userID)
			results[i] = lookupResult{snapshot: snap, err: err}
			continue
		}
		i, svc := i, lk.svc
		wg.Add(1)
		if err := gpool.Global.SubmitWait(ctx, func() {
			defer wg.Done()
			snap, _, err := svc.GetMemberRank(ctx, userID)
			results[i] = lookupResult{snapshot: snap, err: err}
		}); err != nil {
			wg.Done() // 提交失败必须配平，否则 wg.Wait() 永久阻塞
			// 池满/超时：同步执行，保证 GM 查询不被池压力拖失败
			snap, _, err2 := svc.GetMemberRank(ctx, userID)
			results[i] = lookupResult{snapshot: snap, err: err2}
		}
	}
	wg.Wait()

	result := make([]MemberRankEntry, 0, len(entries))
	for i, entry := range entries {
		if lookups[i].svc == nil {
			result = append(result, MemberRankEntry{MemberEntry: entry})
			continue
		}
		if err := results[i].err; err != nil {
			return nil, fmt.Errorf("get rank for %s: %w", lookups[i].key, err)
		}
		result = append(result, MemberRankEntry{
			MemberEntry: entry,
			Snapshot:    results[i].snapshot,
		})
	}
	return result, nil
}

func (m *Manager) Tick(ctx context.Context, now int64) error {
	if m == nil {
		return nil
	}
	m.tickServices(ctx, now)
	return nil
}
