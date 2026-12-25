package rankservice

import (
	"context"
	"strconv"
	"strings"
	"sync"
	"time"

	"common/config"
	"common/gameid"
	rediskeys "common/redis"
	"golib/gpool"
	"golib/zaplog"
	"socialserver/internal/rank/engine"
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
	s := bizId
	round = 0

	// 解析轮次后缀 _r{N}
	if idx := strings.LastIndex(s, "_r"); idx > 0 {
		r, err := strconv.ParseInt(s[idx+2:], 10, 32)
		if err == nil {
			round = int32(r)
			s = s[:idx]
		}
	}

	// 解析多游戏前缀 g{gameId}_（必选项）
	gameId = 0
	if !strings.HasPrefix(s, "g") {
		return 0, "", 0, 0, false
	}
	idx := strings.Index(s, "_")
	if idx <= 1 {
		return 0, "", 0, 0, false
	}
	g, err := strconv.ParseInt(s[1:idx], 10, 32)
	if err != nil {
		return 0, "", 0, 0, false
	}
	gameId = int32(g)
	s = s[idx+1:]

	sep := strings.LastIndex(s, "_")
	if sep <= 0 {
		return 0, "", 0, 0, false
	}
	actIDInt, err := strconv.ParseInt(s[sep+1:], 10, 32)
	if err != nil {
		return 0, "", 0, 0, false
	}
	return gameId, BizType(s[:sep]), int32(actIDInt), round, true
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

	if err := FillConfigFromFiles(gameid.GameId(gameId), bizType, &cfg); err != nil {
		zaplog.LoggerSugar.Warnf("rank: syncFromRedis fill config %s: %v", bizKey, err)
	}

	service, err := m.buildService(ctx, bizType, cfg)
	if err != nil {
		zaplog.LoggerSugar.Warnf("rank: syncFromRedis create service %s: %v", bizKey, err)
		return false
	}

	_, added := m.insertService(bizKey, bizType, service)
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

	logicalKey := NewGameBizKey(gameId, bizType, actID).String()

	m.mu.RLock()
	_, exists := m.engineServices[logicalKey]
	m.mu.RUnlock()
	if exists {
		return // syncFromMongo 已恢复，无需降级
	}

	meta, ok := m.periodicHandler.GetPeriodicMetaFromRedis(logicalKey)
	if !ok {
		return // Redis 元数据不存在（Redis 被清空）→ 依赖 syncFromMongo
	}

	curRound := m.periodicHandler.GetCurRoundFromRedis(logicalKey)
	if curRound <= 0 {
		curRound = 1
	}

	var roundOpen, roundClose int64
	if meta.RoundOpenTime > 0 && meta.RoundCloseTime > 0 {
		// 新格式：有准确的当前轮窗口（周期变更后也能正确恢复）
		roundOpen = meta.RoundOpenTime
		roundClose = meta.RoundCloseTime
	} else {
		// 旧格式降级：按原始周期从 TotalOpenTime 计算（仅对未变更周期的活动准确）
		cycleDurMs := int64(meta.CycleMinutes) * 60 * 1000
		roundOpen = meta.TotalOpenTime + int64(curRound-1)*cycleDurMs
		roundClose = roundOpen + cycleDurMs
		if roundClose > meta.TotalCloseTime {
			roundClose = meta.TotalCloseTime
		}
	}

	saved := engine.PeriodicSavedState{
		CycleMinutes:     meta.CycleMinutes,
		BaseCycleMinutes: meta.BaseCycleMinutes,
		TotalOpenTime:    meta.TotalOpenTime,
		TotalCloseTime:   meta.TotalCloseTime,
		CurrentRound:     curRound,
		RoundOpenTime:    roundOpen,
		RoundCloseTime:   roundClose,
	}
	ps := periodic.StateFromSaved(gameId, string(bizType), actID, saved)
	m.periodicHandler.SetState(logicalKey, ps)
	m.periodicHandler.CleanupHistoricalRounds(ps)
	if m.dao != nil {
		if err := m.dao.SavePeriodicState(logicalKey, ps.ToSavedState()); err != nil {
			zaplog.LoggerSugar.Warnf("rank: tryRecoverPeriodicFromRedis save periodic state %s: %v", logicalKey, err)
		}
	}

	cfg := engine.Config{
		GameID:      gameId,
		BizType:     string(bizType),
		ActID:       actID,
		OpenTime:    roundOpen,
		CloseTime:   roundClose,
		GameEndTime: roundClose,
		RoundIndex:  curRound,
	}
	if err := FillConfigFromFiles(gameid.GameId(gameId), bizType, &cfg); err != nil {
		zaplog.LoggerSugar.Warnf("rank: tryRecoverPeriodicFromRedis fill config %s: %v", logicalKey, err)
	}
	if _, err := m.RegisterRoundService(ctx, string(bizType), logicalKey, cfg); err != nil {
		zaplog.LoggerSugar.Warnf("rank: tryRecoverPeriodicFromRedis register %s round=%d: %v", logicalKey, curRound, err)
		return
	}

	// 待办 A：这条降级路径此前只在内存与 Redis 里把活动恢复起来，MongoDB 里始终没有逻辑文档。
	// 补写一次，否则下次重启 syncFromMongo 依旧看不到它，活动会反复"消失"。
	//
	// 只在文档确实缺失时写：文档已存在说明它比 Redis 元数据更权威，
	// 拿降级推断出的轮次去覆盖会让轮号倒退。overallCfg 是逻辑配置（RoundIndex=0、
	// 时间用 Total* 而非本轮窗口），与 periodic.Handler.Register 的落库形状一致。
	if m.dao != nil {
		if _, exists, err := m.dao.LoadRankConfig(logicalKey); err == nil && !exists {
			overallCfg := engine.Config{
				GameID:     gameId,
				BizType:    string(bizType),
				ActID:      actID,
				OpenTime:   meta.TotalOpenTime,
				CloseTime:  meta.TotalCloseTime,
				RoundIndex: 0,
			}
			if err := FillConfigFromFiles(gameid.GameId(gameId), bizType, &overallCfg); err != nil {
				zaplog.LoggerSugar.Warnf("rank: tryRecoverPeriodicFromRedis fill overall config %s: %v", logicalKey, err)
			}
			if err := m.dao.SaveRankConfigWithPeriodic(logicalKey, overallCfg, saved); err != nil {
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

	// 收集需要扫描的数据库：默认库（兼容历史数据）+ GameRegistry 中已注册游戏的库
	dbSet := make(map[string]struct{})
	dbSet[m.dao.DbNameForGameId(0)] = struct{}{}
	if registry := config.GetGameRegistry(); registry != nil {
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

		key := NewGameBizKey(cfg.GameID, bizType, cfg.ActID).String()
		oldKey := doc.BizKey

		// 若 MongoDB 中的旧文档 key 与新 key 不一致，执行迁移：
		// 保存新文档后删除旧文档，内存服务也重命名到新 key。
		if oldKey != "" && oldKey != key {
			m.mu.Lock()
			if oldSvc, ok := m.engineServices[oldKey]; ok {
				delete(m.services, oldKey)
				delete(m.engineServices, oldKey)
				delete(existingKeys, oldKey)
				m.services[key] = newBizServiceWrapper(bizType, oldSvc)
				m.engineServices[key] = oldSvc
			}
			m.mu.Unlock()
			m.periodicHandler.RemoveState(oldKey)
			if m.dao != nil {
				if doc.Periodic != nil {
					m.dao.SaveRankConfigWithPeriodic(key, cfg, *doc.Periodic)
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

		// 若文档含周期状态，恢复 PeriodicState（仅有效期内的活动）。
		// 当本节点的内存状态落后于 MongoDB（另一节点已推进了轮次）时，强制刷新。
		// 若服务已存在且为一次性（RoundIndex==0），跳过 periodic 状态恢复，
		// 防止类型从 2→1 切换后 MongoDB 旧文档（异步删除尚未落盘）污染内存状态。
		if doc.Periodic != nil {
			if !exists || (existingSvc != nil && existingSvc.GetConfig().RoundIndex > 0) {
				existing := m.periodicHandler.GetState(key)
				if existing == nil || existing.GetCurrentRound() < doc.Periodic.CurrentRound {
					ps := periodic.StateFromSaved(cfg.GameID, string(bizType), cfg.ActID, *doc.Periodic)
					m.periodicHandler.SetState(key, ps)
					// 清理历史轮次残留的 Redis 热数据（重启后 in-memory timer 已丢失）。
					m.periodicHandler.CleanupHistoricalRounds(ps)
					if err := m.dao.SavePeriodicState(key, ps.ToSavedState()); err != nil {
						zaplog.LoggerSugar.Warnf("rank: syncFromMongo save periodic state %s: %v", key, err)
					}
				}
			}
		}

		if exists {
			// 周期排行榜：检测是否另一节点已推进轮次，本节点服务落后需替换。
			// syncFromMongo 已刷新了 PeriodicState，但 engineServices[key] 仍指向旧轮次服务，
			// 导致 canUpdateScore 用旧 CloseTime 判断，误报 ErrInstanceClosed。
			if doc.Periodic != nil && existingSvc != nil {
				curIdx := existingSvc.GetConfig().RoundIndex
				if curIdx > 0 && curIdx < doc.Periodic.CurrentRound {
					existingCfg := existingSvc.GetConfig()
					roundCfg := existingCfg
					roundCfg.OpenTime = doc.Periodic.RoundOpenTime
					roundCfg.CloseTime = doc.Periodic.RoundCloseTime
					roundCfg.GameEndTime = doc.Periodic.RoundCloseTime
					roundCfg.RoundIndex = doc.Periodic.CurrentRound
					roundCfg.CreateTime = doc.Periodic.RoundOpenTime
					if newSvc, replErr := m.ReplaceRoundService(ctx, string(bizType), key, roundCfg); replErr != nil {
						zaplog.LoggerSugar.Warnf("rank: syncFromMongo replace stale periodic service %s round %d→%d: %v",
							key, curIdx, doc.Periodic.CurrentRound, replErr)
					} else {
						zaplog.LoggerSugar.Infof("rank: syncFromMongo replaced stale periodic service %s round %d→%d",
							key, curIdx, doc.Periodic.CurrentRound)
						localNewSvc := newSvc
						// 单点 WarmUp 可丢弃：池满时由后续懒加载/下一轮 syncLoop 兜底。
						if err := gpool.Global.Submit(func() { localNewSvc.WarmUp(context.Background()) }); err != nil {
							zaplog.LoggerSugar.Warnf("rank: syncFromMongo warmup submit failed key=%s: %v", key, err)
						}
					}
				}
			}
			continue
		}

		if cfg.RankCode == "" {
			cfg.RankCode = periodic.FormatRankCode(cfg.GameID, string(bizType), cfg.ActID)
		}
		if err := FillConfigFromFiles(gameid.GameId(cfg.GameID), bizType, &cfg); err != nil {
			zaplog.LoggerSugar.Warnf("rank: syncFromMongo fill config %s: %v", key, err)
		}

		// 周期排行榜：用当前轮的时间窗口替换整体活动时间
		if doc.Periodic != nil {
			cfg.OpenTime = doc.Periodic.RoundOpenTime
			cfg.CloseTime = doc.Periodic.RoundCloseTime
			cfg.GameEndTime = doc.Periodic.RoundCloseTime
			cfg.RoundIndex = doc.Periodic.CurrentRound
		}

		service, err := m.buildService(ctx, bizType, cfg)
		if err != nil {
			zaplog.LoggerSugar.Warnf("rank: sync create service %s: %v", key, err)
			continue
		}

		if _, ok := m.insertService(key, bizType, service); ok {
			added++
		}
	}

	// 「不在 MongoDB」有两种成因：异步写被丢弃（活动仍在进行）或 GM 已删除（活动已结束）。
	// 猜错的后果不对称：误删不可逆，误修复只是幂等地把内存态写回 MongoDB，下一轮还能再判一次。
	// 因此按「活动是否仍在进行」区分，而不是见不到就删——见 docs/rank_optimization.md 第 09 条。
	type repairEntry struct {
		key string
		cfg engine.Config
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
		if activityStillOpen(cfg, now) {
			// 活动仍在进行：MongoDB 缺失只可能是异步写被丢弃，绝不能当作已删除处理，
			// 否则会与 tryRecoverPeriodicFromRedis / applyRankConfigDoc 的恢复路径形成
			// 「30 秒后误删 → 下次又恢复 → 再次误删」的振荡。
			toRepair = append(toRepair, repairEntry{key: key, cfg: cfg})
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
		if err := m.dao.SaveRankConfig(r.key, r.cfg); err != nil {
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
			delete(m.services, key)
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
