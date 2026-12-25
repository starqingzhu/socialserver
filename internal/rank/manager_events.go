package rankservice

import (
	"context"
	"encoding/json"
	"time"

	"common/gameid"
	rediskeys "common/redis"
	"golib/zaplog"
	"socialserver/internal/rank/engine"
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
		delete(m.services, bizKey)
		delete(m.engineServices, bizKey)
	}
	m.mu.Unlock()

	m.periodicHandler.RemoveState(bizKey)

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
// 消息为 JSON 编码的 engine.RankConfigDoc（robot 配置由接收节点从配置文件重新加载）。
func (m *Manager) publishRankCreate(bizKey string, cfg engine.Config, ps *engine.PeriodicSavedState) {
	if m.rdb == nil {
		return
	}
	cfg.RobotTiers = nil
	cfg.RobotInfos = nil
	doc := engine.RankConfigDoc{
		BizKey:   bizKey,
		Config:   cfg,
		Periodic: ps,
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

	if oldKey != "" && oldKey != key {
		m.mu.Lock()
		if oldSvc, ok := m.engineServices[oldKey]; ok {
			delete(m.services, oldKey)
			delete(m.engineServices, oldKey)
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

	if doc.Periodic != nil {
		existing := m.periodicHandler.GetState(key)
		if existing == nil || existing.GetCurrentRound() < doc.Periodic.CurrentRound {
			ps := periodic.StateFromSaved(cfg.GameID, string(bizType), cfg.ActID, *doc.Periodic)
			m.periodicHandler.SetState(key, ps)
			m.periodicHandler.CleanupHistoricalRounds(ps)
			if m.dao != nil {
				if err := m.dao.SavePeriodicState(key, ps.ToSavedState()); err != nil {
					zaplog.LoggerSugar.Warnf("rank: applyRankConfigDoc save periodic state %s: %v", key, err)
				}
			}
		}
	}

	m.mu.RLock()
	_, exists := m.engineServices[key]
	m.mu.RUnlock()
	if exists {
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
	// 钉在某一轮的时间窗口上（periodic.Handler.Register 落库时正是显式把 RoundIndex 归零的）。
	persistedCfg := cfg
	persistedCfg.RoundIndex = 0

	if doc.Periodic != nil {
		cfg.OpenTime = doc.Periodic.RoundOpenTime
		cfg.CloseTime = doc.Periodic.RoundCloseTime
		cfg.GameEndTime = doc.Periodic.RoundCloseTime
		cfg.RoundIndex = doc.Periodic.CurrentRound
	}

	service, err := m.buildService(ctx, bizType, cfg)
	if err != nil {
		zaplog.LoggerSugar.Warnf("rank: applyRankConfigDoc create service %s: %v", key, err)
		return false
	}

	_, inserted := m.insertService(key, bizType, service)

	// 待办 A：只有本节点真的新建了服务才需要补这次落库。广播路径收到的配置此前只活在内存里，
	// 创建节点的写入一旦被丢弃，下一次 syncFromMongo 就会把它当成孤儿走删除分支
	//（serve 端不会为「创建的广播」再写一次 Mongo）。
	// 周期活动写 in-memory state 而不是 doc.Periodic：doc 可能是旧的，
	// 把过期的轮次状态写回去会让轮号倒退。
	if inserted && m.dao != nil {
		if state := m.periodicHandler.GetState(key); state != nil {
			if err := m.dao.SaveRankConfigWithPeriodic(key, persistedCfg, state.ToSavedState()); err != nil {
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
