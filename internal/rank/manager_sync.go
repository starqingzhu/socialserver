package rankservice

import (
	"context"
	"strconv"
	"strings"
	"sync"
	"time"

	"common/config"
	"common/gameid"
	commonrank "common/rank"
	"common/rank/engine"
	rediskeys "common/redis"
	"golib/gpool"
	"golib/zaplog"
	"socialserver/internal/rank/periodic"
)

// syncFromRedis 通过全局活跃服务注册表（rank:{active_services}）发现已有活动并补充注册。
// 零扫描：直接读取已知的注册表 key（全局 + GameRegistry 中每个已注册游戏），
// 命令数是 O(活跃服务数)，与 Redis 全库 key 总量无关。
func (m *Manager) syncFromRedis(ctx context.Context) {
	if m.rdb == nil {
		return
	}

	// 直接构造已知的活跃服务注册表 key，不再 SCAN
	var registryKeys []string
	registryKeys = append(registryKeys, rediskeys.RankActiveServicesKey)
	if registry := config.GetGameRegistry(); registry != nil {
		for _, def := range registry.All() {
			registryKeys = append(registryKeys, rediskeys.GetGameRankActiveServicesKey(def.GameId.Int32()))
		}
	}

	now := time.Now().UnixMilli()
	live := make([]string, 0, 256)
	for _, registryKey := range registryKeys {
		members, err := m.rdb.SMembers(registryKey)
		if err != nil {
			zaplog.LoggerSugar.Warnf("rank: syncFromRedis read %s: %v", registryKey, err)
			continue
		}
		if len(members) == 0 {
			continue
		}
		stale := make([]interface{}, 0)
		for _, mem := range members {
			bizId, deadline, ok := parseRegistryMember(mem)
			if !ok || (deadline > 0 && deadline < now) {
				stale = append(stale, mem)
				continue
			}
			live = append(live, bizId)
		}
		if len(stale) > 0 {
			// 删陈旧成员的同时给注册表 key 续期。
			pipe := m.rdb.Pipeline()
			pipe.SRem(ctx, registryKey, stale...)
			pipe.Expire(ctx, registryKey, coldDataTTL)
			if _, err := pipe.Exec(ctx); err != nil {
				zaplog.LoggerSugar.Warnf("rank: syncFromRedis prune %s: %v", registryKey, err)
			}
		}
	}

	added := 0
	for _, bizId := range live {
		if m.registerFromBizId(ctx, bizId, now) {
			added++
		}
	}
	if added > 0 {
		zaplog.LoggerSugar.Infof("rank: syncFromRedis completed, added=%d", added)
	}
}

// parseBizId 解析 bizId 字符串，要求多游戏前缀 "g{gameId}_"，支持轮次后缀 "_r{N}"。
// 格式示例："g1_balloon_1001" / "g1_balloon_1001_r2"。
// 无 gameId 前缀的旧格式（单游戏时代）已确认下线，直接判失败——对应的注册表成员
// 早已随 coldDataTTL 滑动过期，不会出现。
func parseBizId(bizId string) (gameId int32, bizType BizType, actID int32, round int32, ok bool) {
	// S3：统一委托给 common/rank.ParseBizId，避免 manager 与 DAO 两份解析逻辑漂移。
	p, parsed := commonrank.ParseBizId(bizId)
	if !parsed {
		return 0, "", 0, 0, false
	}
	return p.GameID, BizType(p.BizType), p.ActID, p.Round, true
}

// registerFromBizId 尝试把注册表发现的单个 bizId 注册为内存中的 Service（若尚未注册）。
// 周期排行榜子轮次 BizId 走 tryRecoverPeriodicFromRedis 的降级恢复路径。
func (m *Manager) registerFromBizId(ctx context.Context, bizId string, now int64) bool {
	// 周期排行榜子轮次 BizId（格式 "{bizType}_{actID}_r{N}" 或 "g{gameId}_{bizType}_{actID}_r{N}"）：
	// 尝试从 Redis 元数据降级恢复（主路径是 syncFromMongo），然后跳过常规注册流程。
	if periodic.IsRoundBizId(bizId) {
		m.tryRecoverPeriodicFromRedis(ctx, bizId)
		return false
	}

	gameId, bizType, actID, _, ok := parseBizId(bizId)
	if !ok {
		return false
	}
	// 与 syncFromMongo 的文档过滤同规则：注册表非空时不为未注册游戏（含 gameId=0 的
	// 遗留数据）恢复服务，否则 fillFiles 会因缺少配置管理器刷告警，且服务永远路由不到流量。
	if !config.IsGameKnown(gameid.GameId(gameId)) {
		return false
	}

	bizKey := NewGameBizKey(gameId, bizType, actID).String()

	m.mu.RLock()
	_, exists := m.engineServices[bizKey]
	m.mu.RUnlock()
	if exists {
		return false
	}

	newBizId := NewGameBizKey(gameId, bizType, actID).BizId()
	tmpStore := engine.NewStore(m.rdb, nil, newBizId, nil)
	openTime, closeTime, gameEndTime, ok := tmpStore.LoadActivityTimes()
	if !ok {
		return false
	}

	if closeTime > 0 && now > closeTime+7*86400000 {
		return false
	}

	cfg := engine.Config{
		GameID:      gameId,
		BizType:     string(bizType),
		ActID:       actID,
		OpenTime:    openTime,
		CloseTime:   closeTime,
		GameEndTime: gameEndTime,
	}

	_, added, err := m.registerService(ctx, bizKey, bizType, cfg, registerOptions{fillFiles: true})
	if err != nil {
		zaplog.LoggerSugar.Warnf("rank: syncFromRedis create service %s: %v", bizKey, err)
		return false
	}
	return added
}

// parseRegistryMember 解析注册表成员 "{bizId}:{deadlineMillis}"。bizId 本身不含冒号
// （格式为 "{bizType}_{actID}" 或 "{bizType}_{actID}_r{N}"），故取最后一个冒号切分是安全的。
func parseRegistryMember(mem string) (bizId string, deadline int64, ok bool) {
	idx := strings.LastIndex(mem, ":")
	if idx <= 0 || idx == len(mem)-1 {
		return "", 0, false
	}
	deadline, err := strconv.ParseInt(mem[idx+1:], 10, 64)
	if err != nil {
		return "", 0, false
	}
	return mem[:idx], deadline, true
}

// tryRecoverPeriodicFromRedis 在 syncFromRedis 时遇到周期子轮次 BizId（格式 "{bizType}_{actID}_r{N}" 或 "g{gameId}_{bizType}_{actID}_r{N}"），
// 尝试用 Redis 中的元数据恢复该活动——仅在 syncFromMongo 未能恢复时生效（即 MongoDB 写入在 SIGKILL 前未落盘）。
// 若 Redis 已被清空则静默跳过，依赖 syncFromMongo 从 MongoDB 恢复。
func (m *Manager) tryRecoverPeriodicFromRedis(ctx context.Context, roundBizId string) {
	base, ok := periodic.ExtractRoundBizBase(roundBizId)
	if !ok {
		return
	}
	gameId, bizType, actID, _, ok := parseBizId(base)
	if !ok {
		return
	}
	// 与 syncFromMongo 的文档过滤同规则：注册表非空时不为未注册游戏（含 gameId=0 的
	// 遗留数据）恢复周期服务，否则 fillFiles 会因缺少配置管理器刷告警，且服务永远路由不到流量。
	if !config.IsGameKnown(gameid.GameId(gameId)) {
		return
	}

	logicalKey := NewGameBizKey(gameId, bizType, actID).String()

	m.mu.RLock()
	_, exists := m.engineServices[logicalKey]
	m.mu.RUnlock()
	if exists {
		return // syncFromMongo 已恢复，无需降级
	}

	pk := m.periodicKind()
	if pk == nil {
		return
	}
	meta, ok := pk.handler.GetPeriodicMetaFromRedis(logicalKey)
	if !ok {
		return // Redis 元数据不存在（Redis 被清空）→ 依赖 syncFromMongo
	}

	curRound := pk.handler.GetCurRoundFromRedis(logicalKey)
	if curRound <= 0 {
		curRound = 1
	}

	// meta 只接受 6 字段格式（带准确的当前轮窗口），周期变更后也能正确恢复。
	if meta.RoundOpenTime <= 0 || meta.RoundCloseTime <= 0 {
		return
	}
	roundOpen := meta.RoundOpenTime
	roundClose := meta.RoundCloseTime

	saved := periodic.SavedState{
		CycleMinutes:     meta.CycleMinutes,
		BaseCycleMinutes: meta.BaseCycleMinutes,
		TotalOpenTime:    meta.TotalOpenTime,
		TotalCloseTime:   meta.TotalCloseTime,
		CurrentRound:     curRound,
		RoundOpenTime:    roundOpen,
		RoundCloseTime:   roundClose,
	}
	ps := periodic.StateFromSaved(gameId, string(bizType), actID, saved)
	pk.handler.SetState(logicalKey, ps)
	pk.handler.CleanupHistoricalRounds(ps)
	// 多节点：Redis 里的元数据会在所有空节点上触发恢复路径，只有抢到恢复锁的节点负责落库，
	// 避免重复写 Extra/文档以及轮次回退；锁 30s 过期，持锁节点崩溃后下次 sync 可重试。
	recoverLock := rediskeys.GetRankPeriodicRecoverKey(logicalKey)
	locked, _ := m.rdb.SetNX(recoverLock, "1", 30*time.Second)
	psSaved := ps.ToSavedState()
	psSetFields, psMaxFields := psSaved.ExtraMonotonicFields()
	if locked && m.dao != nil {
		// 文档已存在：只单调更新 Extra（不回退 currentRound/lastCleanedRound）。
		// 文档缺失：先记下来，等下面用完整逻辑配置 + Extra 一次写入（upsert 先建文档再写配置
		// 会留下缺 config 的残缺文档，且会让下面的 exists 检查误判为「已存在」）。
		if _, exists, err := m.dao.LoadRankConfig(logicalKey); err == nil && exists {
			if err := m.dao.UpdateRankConfigExtraMonotonic(logicalKey, psSetFields, psMaxFields); err != nil {
				zaplog.LoggerSugar.Warnf("rank: tryRecoverPeriodicFromRedis save periodic state %s: %v", logicalKey, err)
			}
		}
	}

	cfg := engine.Config{
		GameID:      gameId,
		BizType:     string(bizType),
		ActID:       actID,
		OpenTime:    roundOpen,
		CloseTime:   roundClose,
		GameEndTime: roundClose,
		Scope:       periodic.RoundScope(curRound),
	}
	if err := FillConfigFromFiles(gameid.GameId(gameId), bizType, &cfg); err != nil {
		zaplog.LoggerSugar.Warnf("rank: tryRecoverPeriodicFromRedis fill config %s: %v", logicalKey, err)
	}
	m.setServiceKind(logicalKey, RankTypePeriodic)
	if _, err := m.RegisterRoundService(ctx, string(bizType), logicalKey, cfg); err != nil {
		zaplog.LoggerSugar.Warnf("rank: tryRecoverPeriodicFromRedis register %s round=%d: %v", logicalKey, curRound, err)
		return
	}

	// 待办 A：这条降级路径此前只在内存与 Redis 里把活动恢复起来，MongoDB 里始终没有逻辑文档。
	// 补写一次，否则下次重启 syncFromMongo 依旧看不到它，活动会反复"消失"。
	//
	// 只在文档确实缺失时写：文档已存在说明它比 Redis 元数据更权威，
	// 拿降级推断出的轮次去覆盖会让轮号倒退。overallCfg 是逻辑配置（Scope=""、
	// 时间用 Total* 而非本轮窗口），与 periodic.Handler.Register 的落库形状一致。
	if locked && m.dao != nil {
		if _, exists, err := m.dao.LoadRankConfig(logicalKey); err == nil && !exists {
			overallCfg := engine.Config{
				GameID:    gameId,
				BizType:   string(bizType),
				ActID:     actID,
				OpenTime:  meta.TotalOpenTime,
				CloseTime: meta.TotalCloseTime,
			}
			if err := FillConfigFromFiles(gameid.GameId(gameId), bizType, &overallCfg); err != nil {
				zaplog.LoggerSugar.Warnf("rank: tryRecoverPeriodicFromRedis fill overall config %s: %v", logicalKey, err)
			}
			if err := m.dao.SaveRankConfigWithMonotonicExtra(logicalKey, overallCfg, psSetFields, psMaxFields); err != nil {
				zaplog.LoggerSugar.Warnf("rank: tryRecoverPeriodicFromRedis persist %s: %v", logicalKey, err)
			}
		}
	}
	zaplog.LoggerSugar.Infof("rank: tryRecoverPeriodicFromRedis recovered bizType=%s actID=%d curRound=%d", bizType, actID, curRound)
}

// warmUpAllServices 通过全局协程池并发调用所有已注册服务的 WarmUp（见 docs/rank_optimization.md 第 05 条）。
// 批量场景需要汇总完成，走 SubmitWait + WaitGroup（与 tickServices 同构）。
func (m *Manager) warmUpAllServices(ctx context.Context) {
	m.mu.RLock()
	svcs := make([]*engine.Service, 0, len(m.engineServices))
	for _, svc := range m.engineServices {
		svcs = append(svcs, svc)
	}
	m.mu.RUnlock()
	if len(svcs) == 0 {
		return
	}
	var wg sync.WaitGroup
	for _, svc := range svcs {
		s := svc
		if gpool.Global == nil {
			// 单测/未初始化协程池：退化为顺序执行，避免 nil pointer。
			s.WarmUp(ctx)
			continue
		}
		wg.Add(1)
		if err := gpool.Global.SubmitWait(ctx, func() {
			defer wg.Done()
			s.WarmUp(ctx)
		}); err != nil {
			wg.Done() // 提交失败必须配平，否则 wg.Wait() 永久阻塞
			zaplog.LoggerSugar.Warnf("rank: warmup submit failed: %v", err)
		}
	}
	wg.Wait()
	zaplog.LoggerSugar.Infof("rank: warmUpAllServices completed, services=%d", len(svcs))
}

func activityStillOpen(cfg engine.Config, now int64) bool {
	return cfg.CloseTime == 0 || now < cfg.CloseTime
}

// syncFromMongo 从 MongoDB 同步活动列表：新增本节点缺少的、修复/移除 MongoDB 中缺失配置的。
// 多游戏隔离后，遍历所有已注册游戏的数据库加载配置，不再只扫描默认库。
func (m *Manager) syncFromMongo(ctx context.Context) {
	if m.dao == nil {
		return
	}
	m.mu.RLock()
	existingKeys := make(map[string]struct{}, len(m.engineServices))
	for key := range m.engineServices {
		existingKeys[key] = struct{}{}
	}
	m.mu.RUnlock()

	// 收集需要扫描的数据库：GameRegistry 中已注册游戏的库。
	// 注册表为空（未配置多游戏的单游戏模式）时额外扫描 gameId=0 的库以兼容历史数据；
	// 注册表非空时 base+0 里只会是未注册游戏的遗留文档（见下方 IsGameKnown 过滤），
	// 扫描出来也全部跳过，白做一次全表 Find。
	dbSet := make(map[string]struct{})
	registry := config.GetGameRegistry()
	if registry == nil || registry.IsEmpty() {
		dbSet[m.dao.DbNameForGameId(0)] = struct{}{}
	}
	if registry != nil {
		for _, def := range registry.All() {
			dbSet[config.GameDatabaseName(def.GameId)] = struct{}{}
		}
	}

	var docs []engine.RankConfigDoc
	for dbName := range dbSet {
		dbDocs, err := m.dao.LoadAllRankConfigsFromDB(dbName)
		if err != nil {
			zaplog.LoggerSugar.Warnf("rank: sync from mongo db=%s: %v", dbName, err)
			continue
		}
		docs = append(docs, dbDocs...)
	}

	now := time.Now().UnixMilli()

	mongoKeys := make(map[string]struct{})
	added := 0
	for _, doc := range docs {
		cfg := doc.Config

		bizType := BizType(cfg.BizType)
		if bizType == "" {
			// 输入校验（非兼容兜底）：配置文档必须有 bizType，缺失说明数据损坏，跳过以免污染注册表。
			zaplog.LoggerSugar.Warnf("rank: syncFromMongo skip doc with empty bizType, bizKey=%s actID=%d", doc.BizKey, cfg.ActID)
			continue
		}
		// 输入校验（非兼容兜底）：只恢复注册表内的游戏。gameId=0 等未注册游戏的文档
		// （单游戏时代遗留数据）没有对应的配置管理器，fillFiles 会刷告警，且服务
		// 永远路由不到流量（客户端查询都带已注册游戏的 gameId），跳过。
		if !config.IsGameKnown(gameid.GameId(cfg.GameID)) {
			continue
		}

		key := NewGameBizKey(cfg.GameID, bizType, cfg.ActID).String()
		oldKey := doc.BizKey

		// 若 MongoDB 中的旧文档 key 与新 key 不一致，执行迁移：
		// 保存新文档后删除旧文档，内存服务也重命名到新 key。
		if oldKey != "" && oldKey != key {
			m.mu.Lock()
			if oldSvc, ok := m.engineServices[oldKey]; ok {
				delete(m.engineServices, oldKey)
				delete(existingKeys, oldKey)
				m.engineServices[key] = oldSvc
			}
			if t, ok := m.serviceKinds[oldKey]; ok {
				delete(m.serviceKinds, oldKey)
				m.serviceKinds[key] = t
			}
			m.mu.Unlock()
			if pk := m.periodicKind(); pk != nil {
				pk.handler.RemoveState(oldKey)
			}
			if m.dao != nil {
				if len(doc.Extra) > 0 {
					m.dao.SaveRankConfigWithExtra(key, cfg, doc.Extra)
				} else {
					m.dao.SaveRankConfig(key, cfg)
				}
				m.dao.DeleteRankConfig(oldKey)
			}
		}

		// 超过 7 天的活动不再维护 in-memory 热服务（内存管理）。
		// 其历史轮次查询由 ResolveEngineService 懒加载 MongoDB 周期元数据路由到历史路径，无需恢复状态。
		if cfg.CloseTime > 0 && now > cfg.CloseTime+7*86400000 {
			continue
		}

		mongoKeys[key] = struct{}{}

		// 前置检查：服务已存在时快速路径，同时防止 MongoDB 旧文档污染内存 periodic 状态。
		// 必须在 periodic 状态恢复之前执行，以正确处理类型 2→1 切换场景：
		// GM 删除后异步 MongoDB 删除尚未落盘，此时旧文档仍含 Periodic 字段，
		// 若此节点已通过 Redis 广播注册了新的一次性服务，不能用旧 Periodic 覆盖。
		m.mu.RLock()
		existingSvc, exists := m.engineServices[key]
		m.mu.RUnlock()

		// 类型判定：文档 Extra 含周期状态即周期榜（文档是类型的事实来源）。
		rankType := RankTypeOnce
		if _, ok := periodic.SavedStateFromExtra(doc.Extra); ok {
			rankType = RankTypePeriodic
		}
		// 类型 2→1 切换后旧文档（异步删除尚未落盘）仍含周期状态，而本节点内存里
		// 已经是新的一次性服务（经创建广播注册，Scope 为空）：不能被旧文档误标为周期榜。
		if exists && existingSvc != nil && rankType == RankTypePeriodic {
			if _, isRound := periodic.ParseRoundScope(existingSvc.GetConfig().Scope); !isRound {
				rankType = RankTypeOnce
			}
		}
		m.setServiceKind(key, rankType)

		// 恢复类型私有状态（周期榜：刷新 PeriodicState、替换落后轮次的服务；
		// 若服务已存在且为一次性，跳过恢复，防止类型 2→1 切换后旧文档污染内存状态）。
		kind := m.kindByType(rankType)
		if kind != nil {
			kind.RestoreFromDoc(ctx, key, cfg, doc.Extra, existingSvc)
		}

		if exists {
			// 服务已存在：RestoreFromDoc 已在需要时替换落后的轮次服务，直接跳过注册。
			continue
		}

		_, inserted, err := m.registerService(ctx, key, bizType, cfg, registerOptions{
			fillFiles: true,
			prepare: func(c *engine.Config) {
				// 类型相关的配置改写（周期排行榜：把整体活动时间替换为当前轮时间窗口）
				if kind != nil {
					kind.PrepareServiceConfig(key, c)
				}
			},
		})
		if err != nil {
			zaplog.LoggerSugar.Warnf("rank: sync create service %s: %v", key, err)
			continue
		}
		if inserted {
			m.setServiceKind(key, rankType)
			added++
		}
	}

	// 「不在 MongoDB」有两种成因：异步写被丢弃（活动仍在进行）或 GM 已删除（活动已结束）。
	// 猜错的后果不对称：误删不可逆，误修复只是幂等地把内存态写回 MongoDB，下一轮还能再判一次。
	// 因此按「活动是否仍在进行」区分，而不是见不到就删——见 docs/rank_optimization.md 第 09 条。
	type repairEntry struct {
		key      string
		cfg      engine.Config
		extra    map[string]any
		periodic bool
	}
	repaired := 0
	var toRepair []repairEntry
	var toDelete []string
	m.mu.RLock()
	for key := range existingKeys {
		if _, inMongo := mongoKeys[key]; inMongo {
			continue
		}
		svc, stillExists := m.engineServices[key]
		if !stillExists {
			continue
		}
		cfg := svc.GetConfig()
		entry := repairEntry{key: key, cfg: cfg}
		// 周期榜：内存里的服务配置是「当前轮」的 Scope/窗口，直接落库会把逻辑配置钉死在某轮
		// 并丢失 Extra（轮次状态）。修复时改为逻辑配置（Scope=""、总时间）+ 周期 Extra。
		if state := m.periodicState(key); state != nil {
			open, close := state.GetTotalTimes()
			entry.cfg = cfg
			entry.cfg.OpenTime = open
			entry.cfg.CloseTime = close
			entry.cfg.GameEndTime = close
			entry.cfg.Scope = ""
			entry.extra = state.ToSavedState().ToExtra()
			entry.periodic = true
		}
		if activityStillOpen(entry.cfg, now) {
			// 活动仍在进行：MongoDB 缺失只可能是异步写被丢弃，绝不能当作已删除处理，
			// 否则会与 tryRecoverPeriodicFromRedis / applyRankConfigDoc 的恢复路径形成
			// 「30 秒后误删 → 下次又恢复 → 再次误删」的振荡。
			toRepair = append(toRepair, entry)
			continue
		}
		toDelete = append(toDelete, key)
	}
	m.mu.RUnlock()

	for _, r := range toRepair {
		// 多节点 guard：只有一个节点执行 repair
		repairLock := rediskeys.GetRankRepairKey(r.key)
		locked, _ := m.rdb.SetNX(repairLock, "1", 5*time.Minute)
		if !locked {
			continue
		}
		zaplog.LoggerSugar.Warnf("rank: config %s missing in mongo, repairing (activity still open)", r.key)
		var err error
		if r.periodic {
			saved, ok := periodic.SavedStateFromExtra(r.extra)
			if ok {
				setFields, maxFields := saved.ExtraMonotonicFields()
				err = m.dao.SaveRankConfigWithMonotonicExtra(r.key, r.cfg, setFields, maxFields)
			} else {
				err = m.dao.SaveRankConfigWithExtra(r.key, r.cfg, r.extra)
			}
		} else {
			err = m.dao.SaveRankConfig(r.key, r.cfg)
		}
		if err != nil {
			zaplog.LoggerSugar.Errorf("rank: repair rank config %s failed: %v", r.key, err)
			continue
		}
		repaired++
	}

	type removedEntry struct {
		svc     *engine.Service
		bizType BizType
		actID   int32
	}
	removedSvcs := make([]removedEntry, 0, len(toDelete))
	m.mu.Lock()
	for _, key := range toDelete {
		if svc, ok := m.engineServices[key]; ok {
			cfg := svc.GetConfig()
			removedSvcs = append(removedSvcs, removedEntry{
				svc:     svc,
				bizType: BizType(cfg.BizType),
				actID:   cfg.ActID,
			})
			delete(m.engineServices, key)
		}
	}
	m.mu.Unlock()

	for _, e := range removedSvcs {
		// 活动已结束且 MongoDB 无记录：视为已删除，走统一清理（含此前漏掉的 svc.Cleanup()）。
		m.cleanupServiceData(e.svc, e.bizType, e.actID)
		zaplog.LoggerSugar.Infof("rank: syncFromMongo removed service bizType=%s actID=%d (activity ended, config not in mongo)", e.bizType, e.actID)
	}

	if added > 0 || repaired > 0 || len(removedSvcs) > 0 {
		zaplog.LoggerSugar.Infof("rank: sync from mongo completed, added=%d repaired=%d removed=%d total=%d",
			added, repaired, len(removedSvcs), len(mongoKeys))
	}
}
