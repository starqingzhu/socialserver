package rankservice

import (
	"context"
	"fmt"
	"testing"
	"time"

	commonrank "common/rank"
	rediskeys "common/redis"
	"socialserver/internal/rank/engine"
	"socialserver/internal/rank/periodic"

	goredis "golib/redis"

	"github.com/alicebob/miniredis/v2"
)

// TestHandleMemberDeleteEventEvictsCache 是跨节点删除广播（G4）的回归测试。
//
// 修复前 RemoveMember 只清执行节点的内存 memberGroup，其他节点缓存仍命中，
// GetMemberRank 不会回源 Redis，会返回已删除玩家的旧数据。
// 修复后删除玩家数据会广播 memberDeleteEvent，收到事件的节点逐出该玩家的内存缓存。
func TestHandleMemberDeleteEventEvictsCache(t *testing.T) {
	mr := miniredis.RunT(t)
	rdb := goredis.NewRedis(&goredis.RedisConfig{RedisAddrs: []string{mr.Addr()}})
	if rdb == nil {
		t.Fatalf("NewRedis returned nil for addr %s", mr.Addr())
	}
	m := &Manager{
		rdb:            rdb,
		rankService:    commonrank.NewRedisService(rdb),
		memberIndex:    NewMemberIndex(rdb, memberIndexTTL),
		services:       make(map[string]RankBizService),
		engineServices: make(map[string]*engine.Service),
	}
	m.periodicHandler = periodic.NewHandler(rdb, nil, m)

	now := time.Now().UnixMilli()
	newSvc := func(gameId int32, actID int32) *engine.Service {
		cfg := engine.Config{
			BizType:       "balloon",
			ActID:         actID,
			RankCode:      periodic.FormatRankCode(gameId, "balloon", actID),
			RankPeopleNum: 10,
			OpenTime:      now - int64(time.Hour/time.Millisecond),
			CloseTime:     now + int64(time.Hour/time.Millisecond),
			GameEndTime:   now + int64(time.Hour/time.Millisecond),
		}
		svc, err := m.registerEngine(context.Background(), gameId, "balloon", cfg)
		if err != nil {
			t.Fatalf("registerEngine gameId=%d: %v", gameId, err)
		}
		return svc
	}

	svcG1 := newSvc(1, 1001)
	svcG2 := newSvc(2, 2001)

	const userID = int64(80001)
	if _, err := svcG1.UpsertScore(context.Background(), userID, 100, now, nil); err != nil {
		t.Fatalf("UpsertScore g1: %v", err)
	}
	if _, err := svcG2.UpsertScore(context.Background(), userID, 200, now, nil); err != nil {
		t.Fatalf("UpsertScore g2: %v", err)
	}

	// 模拟执行节点已删除 Redis 中的权威数据（rank:members 映射），
	// 但本节点（广播接收方）内存 memberGroup 仍命中——这正是 G4 修复的跨节点不一致窗口。
	membersKey := rediskeys.GetRankMembersKey("g1_balloon_1001")
	if _, err := rdb.HDel(membersKey, fmt.Sprintf("%d", userID)); err != nil {
		t.Fatalf("HDel member mapping: %v", err)
	}

	// 广播前：本节点内存缓存仍命中（GetMemberRank 返回旧数据）
	if snap, _, err := svcG1.GetMemberRank(context.Background(), userID); err != nil || snap == nil {
		t.Fatalf("用例前提不成立：逐出前应命中内存缓存（snap=%v err=%v）", snap, err)
	}

	payload := fmt.Sprintf(`{"gameId":1,"userId":%d}`, userID)
	m.handleMemberDeleteEvent(payload)

	// g1 的缓存被逐出：再查应未命中（nil snapshot），且不能报错
	snap, _, err := svcG1.GetMemberRank(context.Background(), userID)
	if err != nil {
		t.Fatalf("GetMemberRank g1 after evict: %v", err)
	}
	if snap != nil {
		t.Fatalf("g1 缓存未被逐出：仍返回 %+v", snap)
	}
	// g2（其他游戏）不受影响
	snap2, _, err := svcG2.GetMemberRank(context.Background(), userID)
	if err != nil {
		t.Fatalf("GetMemberRank g2: %v", err)
	}
	if snap2 == nil {
		t.Fatal("g2 的缓存被误逐出")
	}
}
