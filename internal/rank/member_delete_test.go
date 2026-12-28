package rankservice

import (
	"context"
	"testing"
	"time"

	commonrank "common/rank"
	"common/rank/engine"
	rediskeys "common/redis"
	"socialserver/internal/rank/periodic"

	goredis "golib/redis"

	"github.com/alicebob/miniredis/v2"
)

// newMemberDeleteManager 起一个 miniredis 支撑的 Manager（无 dao、无本地服务），
// 用于验证本节点没有 engine.Service 时的 Store 兜底删除路径。
func newMemberDeleteManager(t *testing.T) (*Manager, *miniredis.Miniredis, *goredis.Redis) {
	t.Helper()
	mr := miniredis.RunT(t)
	rdb := goredis.NewRedis(&goredis.RedisConfig{RedisAddrs: []string{mr.Addr()}})
	if rdb == nil {
		t.Fatalf("NewRedis returned nil for addr %s", mr.Addr())
	}
	m := &Manager{
		rdb:            rdb,
		rankService:    commonrank.NewRedisService(rdb),
		memberIndex:    NewMemberIndex(rdb, memberIndexTTL),
		engineServices: make(map[string]*engine.Service),
	}
	m.initKinds(rdb, nil)
	return m, mr, rdb
}

// TestRemoveMemberForDeleteFallbackOneOff 验证本节点无服务时的兜底删除：
// 走同一套 Lua 原子脚本删成员映射、扣减人数，且入口与 Store 使用的是同一个 bizId。
func TestRemoveMemberForDeleteFallbackOneOff(t *testing.T) {
	m, mr, rdb := newMemberDeleteManager(t)
	const gameId, actID = int32(0), int32(20)
	const bizType BizType = "dtf"
	const userID = int64(90001)

	bizKey := NewGameBizKey(gameId, bizType, actID)
	store := engine.NewStore(rdb, nil, bizKey.BizId(), nil)
	groupID, _, _, _, err := store.AssignGroup(bizKey.RankCode(), userID, 2)
	if err != nil {
		t.Fatalf("AssignGroup: %v", err)
	}
	if g, _ := store.LoadGroupByID(groupID); g == nil || g.RealCount != 1 {
		t.Fatalf("用例前提不成立：分组 realCount 应为 1，got %+v", g)
	}

	removed, err := m.RemoveMemberForDelete(gameId, MemberEntry{BizType: bizType, ActID: actID, GroupID: groupID}, userID)
	if err != nil {
		t.Fatalf("RemoveMemberForDelete: %v", err)
	}
	if !removed {
		t.Fatal("成员存在且分组未结算，应返回 removed=true")
	}
	if _, found, _ := store.GetMember(userID); found {
		t.Fatal("成员映射未删除")
	}
	if g, _ := store.LoadGroupByID(groupID); g == nil || g.RealCount != 0 {
		t.Fatalf("realCount 应扣减到 0，got %+v", g)
	}
	if v := mr.HGet(rediskeys.GetRankMembersKey(bizKey.BizId()), "90001"); v != "" {
		t.Fatalf("rank:members 仍残留成员映射: %q", v)
	}
}

// TestRemoveMemberForDeleteSkipsSettledGroup 验证已结算分组不删除：
// 返回 removed=false，成员映射与分组计数都保持不变，避免破坏历史排名。
func TestRemoveMemberForDeleteSkipsSettledGroup(t *testing.T) {
	m, _, rdb := newMemberDeleteManager(t)
	const gameId, actID = int32(0), int32(21)
	const bizType BizType = "dts"
	const userID = int64(90002)

	bizKey := NewGameBizKey(gameId, bizType, actID)
	store := engine.NewStore(rdb, nil, bizKey.BizId(), nil)
	groupID, _, _, _, err := store.AssignGroup(bizKey.RankCode(), userID, 2)
	if err != nil {
		t.Fatalf("AssignGroup: %v", err)
	}
	if _, err := store.MarkGroupSettled(groupID); err != nil {
		t.Fatalf("MarkGroupSettled: %v", err)
	}

	removed, err := m.RemoveMemberForDelete(gameId, MemberEntry{BizType: bizType, ActID: actID, GroupID: groupID}, userID)
	if err != nil {
		t.Fatalf("RemoveMemberForDelete: %v", err)
	}
	if removed {
		t.Fatal("已结算分组不应返回 removed=true")
	}
	if _, found, _ := store.GetMember(userID); !found {
		t.Fatal("已结算分组不应删除成员映射")
	}
	if g, _ := store.LoadGroupByID(groupID); g == nil || g.State != engine.GroupStateSettled || g.RealCount != 1 {
		t.Fatalf("已结算分组状态/计数不应被修改，got %+v", g)
	}
}

// TestRemoveMemberForDeleteFallbackPeriodicRound 验证周期榜兜底删除解析当前轮 bizId
// （"{bizId}_r{N}"）：成员映射写在轮次 bizId 下，而非逻辑 bizId。
func TestRemoveMemberForDeleteFallbackPeriodicRound(t *testing.T) {
	m, mr, rdb := newMemberDeleteManager(t)
	const gameId, actID = int32(0), int32(22)
	const bizType BizType = "dtp"
	const userID = int64(90003)
	const round = int32(3)

	logicalKey := NewGameBizKey(gameId, bizType, actID).String()
	m.setServiceKind(logicalKey, RankTypePeriodic)
	// 本节点无 PeriodicState，轮次从 Redis 当前轮号读取（其他节点推进的轮次）。
	mr.Set(rediskeys.GetRankPeriodicCurRoundKey(logicalKey), "3")

	roundBizId := periodic.FormatRoundBizId(gameId, string(bizType), actID, round)
	rankCode := periodic.FormatRankCode(gameId, string(bizType), actID)
	store := engine.NewStore(rdb, nil, roundBizId, nil)
	groupID, _, _, _, err := store.AssignGroup(rankCode, userID, 2)
	if err != nil {
		t.Fatalf("AssignGroup: %v", err)
	}
	// 逻辑 bizId 下不应有任何数据，确保测试走的是轮次 bizId。
	logicalStore := engine.NewStore(rdb, nil, NewGameBizKey(gameId, bizType, actID).BizId(), nil)
	if _, found, _ := logicalStore.GetMember(userID); found {
		t.Fatal("用例前提不成立：逻辑 bizId 下不应有成员")
	}

	removed, err := m.RemoveMemberForDelete(gameId, MemberEntry{BizType: bizType, ActID: actID, GroupID: groupID}, userID)
	if err != nil {
		t.Fatalf("RemoveMemberForDelete: %v", err)
	}
	if !removed {
		t.Fatal("周期榜按当前轮 bizId 应能删除成员")
	}
	if _, found, _ := store.GetMember(userID); found {
		t.Fatal("周期轮次成员映射未删除")
	}
}

// TestRemoveMemberForDeletePrefersLocalService 验证本节点有服务时走 Service.RemoveMember，
// 同步清理内存缓存并删除成员。
func TestRemoveMemberForDeletePrefersLocalService(t *testing.T) {
	m, _, rdb := newMemberDeleteManager(t)
	const gameId, actID = int32(0), int32(23)
	const bizType BizType = "dtl"
	const userID = int64(90004)
	now := time.Now().UnixMilli()

	svc, err := m.registerEngine(context.Background(), gameId, bizType, engine.Config{
		BizType:       string(bizType),
		ActID:         actID,
		RankCode:      periodic.FormatRankCode(gameId, string(bizType), actID),
		RankPeopleNum: 10,
		OpenTime:      now - int64(time.Hour/time.Millisecond),
		CloseTime:     now + int64(time.Hour/time.Millisecond),
		GameEndTime:   now + int64(time.Hour/time.Millisecond),
	})
	if err != nil {
		t.Fatalf("registerEngine: %v", err)
	}
	if _, err := svc.UpsertScore(context.Background(), userID, 100, now, nil); err != nil {
		t.Fatalf("UpsertScore: %v", err)
	}

	removed, err := m.RemoveMemberForDelete(gameId, MemberEntry{BizType: bizType, ActID: actID, GroupID: 1}, userID)
	if err != nil {
		t.Fatalf("RemoveMemberForDelete: %v", err)
	}
	if !removed {
		t.Fatal("本地有服务时应返回 removed=true")
	}
	if _, ok := svc.GetMemberGroupID(userID); ok {
		t.Fatal("本地服务内存映射应被清了")
	}
	_ = rdb
}
