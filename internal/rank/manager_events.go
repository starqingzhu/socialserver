package rankservice

import (
	"context"
	"encoding/json"
	"time"

	"common/gameid"
	"common/rank/engine"
	rediskeys "common/redis"
	"golib/zaplog"
	"socialserver/internal/rank/periodic"
)

// handleDeleteEvent 处理一条排行榜删除事件（bizKey 为 FormatLogicalKey 格式 "g{gameId}_{bizType}:{actID}"）。
// 从订阅循环中抽出以便单测直接驱动。
//
// bizType/actID 必须取自 svc.GetConfig() 而不是解析 bizKey：bizKey 带 "g{gameId}_" 前缀，
// 按冒号切分得到的 "g1_balloon" 不是真实 bizType，而成员索引条目当初是用真实 bizType 写入的，
// 两者不匹配会让 RemoveUserEntries 静默清不掉（只能靠 7 天 TTL 兜底）。
func (m *Manager) handleDeleteEvent(bizKey string) {
	if bizKey == "" {
		return
	}

	m.mu.Lock()
	svc, ok := m.engineServices[bizKey]
	if ok {
		delete(m.engineServices, bizKey)
	}
	m.mu.Unlock()

	if kind := m.kindFor(bizKey); kind != nil {
		kind.Remove(bizKey)
	} else if ph := m.periodicHandler(); ph != nil {
		ph.RemoveState(bizKey)
	}
	m.clearServiceKind(bizKey)

	if ok {
		zaplog.LoggerSugar.Infof("rank: subscribeDeleteEvents received delete bizKey=%s, cleaning up", bizKey)
		cfg := svc.GetConfig()
		m.cleanupServiceData(svc, BizType(cfg.BizType), cfg.ActID)
	}
}

// memberDeleteEvent 是 RankMemberDeleteChannel 的消息体。
type memberDeleteEvent struct {
	GameID int32 `json:"gameId"`
	UserID int64 `json:"userId"`
}

// PublishMemberDelete 广播「删除玩家排行榜数据」事件，通知其他节点逐出该玩家的内存缓存。
// 执行节点自身已做内存清理，不依赖广播；广播失败仅留下跨节点缓存不一致窗口（7 天 TTL 兜底）。
func (m *Manager) PublishMemberDelete(gameId int32, userID int64) {
	if m.rdb == nil {
		return
	}
	data, err := json.Marshal(memberDeleteEvent{GameID: gameId, UserID: userID})
	if err != nil {
		zaplog.LoggerSugar.Warnf("rank: PublishMemberDelete marshal userId=%d: %v", userID, err)
		return
	}
	if _, err := m.rdb.Publish(rediskeys.RankMemberDeleteChannel, string(data)); err != nil {
		zaplog.LoggerSugar.Warnf("rank: PublishMemberDelete userId=%d: %v", userID, err)
	}
}

// handleMemberDeleteEvent 处理一条玩家删除事件：逐出本节点所有（该游戏的）服务中
// 该用户的 memberGroup 内存缓存。从订阅循环中抽出以便单测直接驱动。
func (m *Manager) handleMemberDeleteEvent(payload string) {
	var ev memberDeleteEvent
	if err := json.Unmarshal([]byte(payload), &ev); err != nil || ev.UserID == 0 {
		zaplog.LoggerSugar.Warnf("rank: handleMemberDeleteEvent invalid payload=%q: %v", payload, err)
		return
	}
	svcs := m.snapshotServices()
	for _, svc := range svcs {
		if svc == nil {
			continue
		}
		if cfg := svc.GetConfig(); cfg.GameID == ev.GameID {
			svc.EvictMemberCache(ev.UserID)
		}
	}
}

// subscribeMemberDeleteEvents 订阅玩家删除广播，收到后逐出本节点对应玩家的内存缓存。
// 连接断开后自动重连，与 subscribeDeleteEvents 保持一致。
func (m *Manager) subscribeMemberDeleteEvents() {
	if m.rdb == nil {
		return
	}
	for {
		select {
		case <-m.stopCh:
			return
		default:
		}

		ps, err := m.rdb.Subscribe(rediskeys.RankMemberDeleteChannel)
		if err != nil {
			zaplog.LoggerSugar.Errorf("rank: subscribe member delete channel: %v", err)
			select {
			case <-m.stopCh:
				return
			case <-time.After(5 * time.Second):
			}
			continue
		}

		ch := ps.Channel()
	loop:
		for {
			select {
			case <-m.stopCh:
				ps.Close()
				return
			case msg, ok := <-ch:
				if !ok {
					zaplog.LoggerSugar.Warnf("rank: member delete channel closed, reconnecting")
					break loop
				}
				m.handleMemberDeleteEvent(msg.Payload)
			}
		}
		ps.Close()
	}
}

// subscribeDeleteEvents 订阅排行榜删除广播，收到消息后立即在本节点移除对应 Service。
// 连接断开后自动重连，与 subscribeCreateEvents 保持一致。
func (m *Manager) subscribeDeleteEvents() {
	if m.rdb == nil {
		return
	}
	for {
		select {
		case <-m.stopCh:
			return
		default:
		}

		ps, err := m.rdb.Subscribe(rediskeys.RankDeleteChannel)
		if err != nil {
			zaplog.LoggerSugar.Errorf("rank: subscribe delete channel: %v", err)
			select {
			case <-m.stopCh:
				return
			case <-time.After(5 * time.Second):
			}
			continue
		}

		ch := ps.Channel()
	loop:
		for {
			select {
			case <-m.stopCh:
				ps.Close()
				return
			case msg, ok := <-ch:
				if !ok {
					zaplog.LoggerSugar.Warnf("rank: delete channel closed, reconnecting")
					break loop
				}
				m.handleDeleteEvent(msg.Payload)
			}
		}
		ps.Close()
	}
}

// activityStillOpen 判断活动是否仍在进行中：CloseTime==0 为常驻活动，now < CloseTime 为未到关闭时间。
// syncFromMongo 用它区分 MongoDB 缺失配置的两种成因——仍在进行中只可能是异步写被丢弃（应修复），
// 已结束则视为 GM 已删除（应删除）。删除不可逆而修复幂等自愈，见 docs/rank_optimization.md 第 09 条。

// publishRankCreate 广播排行榜创建事件，通知其他节点立即同步。
// 消息为 JSON 编码的 engine.RankConfigDoc（robot 配置由接收节点从配置文件重新加载，
// 类型私有状态放在 Extra 不透明字段中）。
func (m *Manager) publishRankCreate(bizKey string, cfg engine.Config, extra map[string]any) {
	if m.rdb == nil {
		return
	}
	cfg.FillerConfig = nil
	doc := engine.RankConfigDoc{
		BizKey: bizKey,
		Config: cfg,
		Extra:  extra,
	}
	if len(doc.Extra) == 0 {
		doc.Extra = nil
	}
	data, err := json.Marshal(doc)
	if err != nil {
		zaplog.LoggerSugar.Warnf("rank: publishRankCreate marshal bizKey=%s: %v", bizKey, err)
		return
	}
	if _, err := m.rdb.Publish(rediskeys.RankCreateChannel, string(data)); err != nil {
		zaplog.LoggerSugar.Warnf("rank: publishRankCreate bizKey=%s: %v", bizKey, err)
	}
}

// publishRankUpdate 广播排行榜配置更新（GM 修改时间窗口/周期榜轮次推进后同步逻辑配置与状态）。
// 消息复用 engine.RankConfigDoc：Config 为更新后的逻辑配置，Extra 为周期状态（一次性为 nil）。
func (m *Manager) publishRankUpdate(bizKey string, cfg engine.Config, extra map[string]any) {
	if m.rdb == nil {
		return
	}
	cfg.FillerConfig = nil
	doc := engine.RankConfigDoc{
		BizKey: bizKey,
		Config: cfg,
		Extra:  extra,
	}
	if len(doc.Extra) == 0 {
		doc.Extra = nil
	}
	data, err := json.Marshal(doc)
	if err != nil {
		zaplog.LoggerSugar.Warnf("rank: publishRankUpdate marshal bizKey=%s: %v", bizKey, err)
		return
	}
	if _, err := m.rdb.Publish(rediskeys.RankUpdateChannel, string(data)); err != nil {
		zaplog.LoggerSugar.Warnf("rank: publishRankUpdate bizKey=%s: %v", bizKey, err)
	}
}

// handleRankUpdateEvent 处理一条配置更新广播：
//   - 周期榜：恢复/同步周期状态（总时间窗口与轮次），必要时替换落后的本地服务；
//   - 一次性榜：把非时间字段（如人数/门槛）应用到本节点服务。
//
// 本地缺失服务时走 applyRankConfigDoc 补建，避免广播丢失后节点长期缺服务。
func (m *Manager) handleRankUpdateEvent(payload string) {
	var doc engine.RankConfigDoc
	if err := json.Unmarshal([]byte(payload), &doc); err != nil || doc.BizKey == "" {
		zaplog.LoggerSugar.Warnf("rank: handleRankUpdateEvent invalid payload=%q: %v", payload, err)
		return
	}
	cfg := doc.Config
	bizType := BizType(cfg.BizType)
	if bizType == "" {
		return
	}
	key := NewGameBizKey(cfg.GameID, bizType, cfg.ActID).String()
	if key != doc.BizKey {
		key = doc.BizKey
	}
	_, isPeriodic := periodic.SavedStateFromExtra(doc.Extra)

	m.mu.RLock()
	existing := m.engineServices[key]
	m.mu.RUnlock()

	if isPeriodic {
		if existing == nil {
			m.applyRankConfigDoc(context.Background(), doc)
			return
		}
		if kind := m.kindByType(RankTypePeriodic); kind != nil {
			kind.RestoreFromDoc(context.Background(), key, cfg, doc.Extra, existing)
		}
		// 周期榜的时间字段是轮次窗口，不能被逻辑总时间覆盖；只同步其他可变字段。
		patch := engine.PatchFromConfig(cfg)
		patch.OpenTime, patch.CloseTime, patch.GameEndTime = nil, nil, nil
		existing.UpdateConfig(patch)
		return
	}

	if existing == nil {
		m.applyRankConfigDoc(context.Background(), doc)
		return
	}
	existing.UpdateConfig(engine.PatchFromConfig(cfg))
}

// subscribeUpdateEvents 订阅配置更新广播，收到后立即应用到本节点。
func (m *Manager) subscribeUpdateEvents() {
	if m.rdb == nil {
		return
	}
	for {
		select {
		case <-m.stopCh:
			return
		default:
		}

		ps, err := m.rdb.Subscribe(rediskeys.RankUpdateChannel)
		if err != nil {
			zaplog.LoggerSugar.Errorf("rank: subscribe update channel: %v", err)
			select {
			case <-m.stopCh:
				return
			case <-time.After(5 * time.Second):
			}
			continue
		}

		ch := ps.Channel()
	loop:
		for {
			select {
			case <-m.stopCh:
				ps.Close()
				return
			case msg, ok := <-ch:
				if !ok {
					zaplog.LoggerSugar.Warnf("rank: update channel closed, reconnecting")
					break loop
				}
				m.handleRankUpdateEvent(msg.Payload)
			}
		}
		ps.Close()
	}
}

// applyRankConfigDoc 从配置文档在本节点注册引擎服务（如已存在则跳过）。
// 供 subscribeCreateEvents 收到广播后调用，逻辑与 syncFromMongo 的单文档处理一致。
func (m *Manager) applyRankConfigDoc(ctx context.Context, doc engine.RankConfigDoc) bool {
	cfg := doc.Config
	bizType := BizType(cfg.BizType)
	if bizType == "" {
		// 输入校验（非兼容兜底）：广播文档必须有 bizType，缺失说明发送端数据损坏，拒绝注册。
		zaplog.LoggerSugar.Warnf("rank: applyRankConfigDoc skip doc with empty bizType, bizKey=%s", doc.BizKey)
		return false
	}

	key := NewGameBizKey(cfg.GameID, bizType, cfg.ActID).String()
	oldKey := doc.BizKey

	// 类型判定：文档 Extra 含周期状态即周期榜（广播/文档是类型的权威来源）。
	rankType := RankTypeOnce
	if _, ok := periodic.SavedStateFromExtra(doc.Extra); ok {
		rankType = RankTypePeriodic
	}
	// 本节点已有一次性服务（Scope 为空）时，老旧周期文档不能把它误标为周期榜。
	m.mu.RLock()
	existingBefore := m.engineServices[key]
	m.mu.RUnlock()
	if existingBefore != nil && rankType == RankTypePeriodic {
		if _, isRound := periodic.ParseRoundScope(existingBefore.GetConfig().Scope); !isRound {
			rankType = RankTypeOnce
		}
	}

	if oldKey != "" && oldKey != key {
		m.mu.Lock()
		if oldSvc, ok := m.engineServices[oldKey]; ok {
			delete(m.engineServices, oldKey)
			m.engineServices[key] = oldSvc
		}
		if t, ok := m.serviceKinds[oldKey]; ok {
			delete(m.serviceKinds, oldKey)
			m.serviceKinds[key] = t
		}
		m.mu.Unlock()
		if kind := m.kindFor(oldKey); kind != nil {
			kind.Remove(oldKey)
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
	m.setServiceKind(key, rankType)

	kind := m.kindByType(rankType)
	m.mu.RLock()
	existingSvc := m.engineServices[key]
	m.mu.RUnlock()
	if kind != nil {
		kind.RestoreFromDoc(ctx, key, cfg, doc.Extra, existingSvc)
	}

	if existingSvc != nil {
		return false
	}

	if cfg.RankCode == "" {
		cfg.RankCode = periodic.FormatRankCode(cfg.GameID, string(bizType), cfg.ActID)
	}
	if err := FillConfigFromFiles(gameid.GameId(cfg.GameID), bizType, &cfg); err != nil {
		zaplog.LoggerSugar.Warnf("rank: applyRankConfigDoc fill config %s: %v", key, err)
	}

	// 落库用的快照必须在下面为「当前轮」改写时间字段**之前**取。
	// SaveRankConfig 只做 $set:{config:...}，若把改写后的 cfg 写进去，逻辑配置会被永久
	// 钉在某一轮的时间窗口上（逻辑配置的 Scope 必须为空）。
	persistedCfg := cfg
	persistedCfg.Scope = ""

	svcCfg := cfg
	if kind != nil {
		kind.PrepareServiceConfig(key, &svcCfg)
	}

	service, err := m.buildService(ctx, bizType, svcCfg)
	if err != nil {
		zaplog.LoggerSugar.Warnf("rank: applyRankConfigDoc create service %s: %v", key, err)
		return false
	}

	_, inserted := m.insertService(key, service)
	if inserted {
		m.setServiceKind(key, rankType)
	}

	// 待办 A：只有本节点真的新建了服务才需要补这次落库。广播路径收到的配置此前只活在内存里，
	// 创建节点的写入一旦被丢弃，下一次 syncFromMongo 就会把它当成孤儿走删除分支
	//（serve 端不会为「创建的广播」再写一次 Mongo）。
	// 周期活动落库用本地最新 state 而不是广播里的 doc.Extra：doc 可能是旧的，
	// 把过期的轮次状态写回去会让轮号倒退。
	if inserted && m.dao != nil {
		if state := m.periodicState(key); state != nil {
			saved := state.ToSavedState()
			setFields, maxFields := saved.ExtraMonotonicFields()
			if err := m.dao.SaveRankConfigWithMonotonicExtra(key, persistedCfg, setFields, maxFields); err != nil {
				zaplog.LoggerSugar.Warnf("rank: applyRankConfigDoc persist periodic config %s: %v", key, err)
			}
		} else if err := m.dao.SaveRankConfig(key, persistedCfg); err != nil {
			zaplog.LoggerSugar.Warnf("rank: applyRankConfigDoc persist config %s: %v", key, err)
		}
	}
	return inserted
}

// subscribeCreateEvents 订阅排行榜创建广播，收到消息后立即在本节点注册对应 Service。
// 连接断开后自动重连，与 subscribeDeleteEvents 保持一致。
func (m *Manager) subscribeCreateEvents() {
	if m.rdb == nil {
		return
	}
	for {
		select {
		case <-m.stopCh:
			return
		default:
		}

		ps, err := m.rdb.Subscribe(rediskeys.RankCreateChannel)
		if err != nil {
			zaplog.LoggerSugar.Errorf("rank: subscribe create channel: %v", err)
			select {
			case <-m.stopCh:
				return
			case <-time.After(5 * time.Second):
			}
			continue
		}

		ch := ps.Channel()
	loop:
		for {
			select {
			case <-m.stopCh:
				ps.Close()
				return
			case msg, ok := <-ch:
				if !ok {
					zaplog.LoggerSugar.Warnf("rank: create channel closed, reconnecting")
					break loop
				}
				var doc engine.RankConfigDoc
				if err := json.Unmarshal([]byte(msg.Payload), &doc); err != nil {
					zaplog.LoggerSugar.Warnf("rank: subscribeCreateEvents unmarshal: %v", err)
					continue
				}
				added := m.applyRankConfigDoc(context.Background(), doc)
				if added {
					zaplog.LoggerSugar.Infof("rank: subscribeCreateEvents applied bizKey=%s", doc.BizKey)
				}
			}
		}
		ps.Close()
	}
}
