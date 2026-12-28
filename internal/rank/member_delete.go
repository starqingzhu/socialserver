package rankservice

import (
	"fmt"

	"common/gameid"
	commonrank "common/rank"
	"common/rank/engine"
	"golib/zaplog"
	"socialserver/internal/rank/periodic"
)

// RemoveMemberForDelete 移除玩家在单个排行榜条目（MemberEntry）中的成员数据。
// 返回 removed=true 表示确实执行了移除（成员映射存在且分组未结算）。
//
// 多节点：服务只在部分节点内存中，其他节点上的 svc 为 nil。此前调用方直接跳过，
// 导致服务分布不均时漏删。这里优先走本节点内存服务（可同步内存缓存），
// 本节点没有服务时直接基于 Store 操作 Redis/Mongo（与 engine.Service.RemoveMember 同一套
// 原子脚本与删除队列），保证任意节点执行都能删干净。
func (m *Manager) RemoveMemberForDelete(gameId int32, entry MemberEntry, userID int64) (bool, error) {
	if m == nil {
		return false, nil
	}
	if svc := m.GetEngineService(gameId, entry.BizType, entry.ActID); svc != nil {
		if err := svc.RemoveMember(userID); err != nil {
			return false, err
		}
		return true, nil
	}
	return m.removeMemberByStore(gameId, entry, userID)
}

// removeMemberByStore 是本节点无 engine.Service 时的兜底移除路径。
func (m *Manager) removeMemberByStore(gameId int32, entry MemberEntry, userID int64) (bool, error) {
	if m.rdb == nil {
		return false, nil
	}
	bizType := entry.BizType
	actID := entry.ActID
	logicalKey := NewGameBizKey(gameId, bizType, actID).String()

	// 解析实际存储 bizId：周期榜使用当前轮次（"{bizId}_r{N}"），一次性榜使用逻辑 bizId。
	bizId := NewGameBizKey(gameId, bizType, actID).BizId()
	if m.RankTypeOf(gameId, bizType, actID) == RankTypePeriodic {
		round := defaultRound
		if state := m.periodicState(logicalKey); state != nil {
			if pk := m.periodicKind(); pk != nil {
				round = pk.handler.ResolveCurrentRound(state)
			} else if r := state.GetCurrentRound(); r > 0 {
				round = r
			}
		} else if pk := m.periodicKind(); pk != nil {
			if r := pk.handler.GetCurRoundFromRedis(logicalKey); r > 0 {
				round = r
			}
		}
		if round <= 0 {
			round = defaultRound
		}
		bizId = periodic.FormatRoundBizId(gameId, string(bizType), actID, round)
	}

	store := engine.NewStore(m.rdb, m.dao, bizId, nil)
	groupID, found, err := store.GetMember(userID)
	if err != nil {
		return false, fmt.Errorf("lookup member user=%d bizId=%s: %w", userID, bizId, err)
	}
	if !found {
		return false, nil
	}

	// 已结算分组保留历史排名与成员映射，不删除。
	if g, _ := store.LoadGroupByID(groupID); g != nil && g.State == engine.GroupStateSettled {
		return false, nil
	}

	rankCode := periodic.FormatRankCode(gameId, string(bizType), actID)
	instanceID := commonrank.NewInstanceID(rankCode, bizId, fmt.Sprintf("group_%d", groupID))

	capacity := m.memberDeleteCapacity(gameId, bizType)
	_, settled, err := store.RemoveMemberFromGroup(groupID, userID, capacity)
	if err != nil {
		return false, fmt.Errorf("remove member from group bizId=%s group=%d user=%d: %w", bizId, groupID, userID, err)
	}
	if settled {
		return false, nil
	}

	// 原子脚本确认分组未结算后再清理 rank:mb 与 Mongo 文档，避免并发结算时误删历史数据。
	if err := store.DeleteMemberFromMb(instanceID, userID); err != nil {
		zaplog.LoggerSugar.Warnf("rank: fallback delete member mb bizId=%s user=%d: %v", bizId, userID, err)
	}
	store.QueueDeleteMemberDocs(userID, groupID)
	return true, nil
}

// memberDeleteCapacity 读取 RankBase 配置中的人数上限（供原子脚本判断 full→open 恢复）。
// 配置不可用时返回 0，脚本按 cap<=0 跳过状态恢复，不影响人数扣减。
func (m *Manager) memberDeleteCapacity(gameId int32, bizType BizType) int32 {
	base, err := loadRankBase(gameid.GameId(gameId), bizType)
	if err != nil || base == nil {
		return 0
	}
	return base.RankPeopleNum
}
