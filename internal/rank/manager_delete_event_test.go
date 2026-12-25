package rankservice

import (
	"context"
	"testing"
	"time"

	commonrank "common/rank"
	"socialserver/internal/rank/engine"
	"socialserver/internal/rank/periodic"

	goredis "golib/redis"

	"github.com/alicebob/miniredis/v2"
)

// TestHandleDeleteEventCleansMemberIndex 是删除广播路径的回归测试。
//
// bizKey 的格式是 "g{gameId}_{bizType}:{actID}"（如 "g1_balloon:1001"）。修复前
// subscribeDeleteEvents 用 LastIndex(":") 切分出的"bizType"实为 "g1_balloon"，
// 而成员索引条目当初是用真实 bizType "balloon" 写入的——两者不匹配导致
// RemoveUserEntries 静默失效，索引残留只能靠 7 天 TTL 兜底。
// 修复后 bizType/actID 取自 svc.GetConfig()，本用例断言索引条目被真正清掉。
func TestHandleDeleteEventCleansMemberIndex(t *testing.T) {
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
	cfg := engine.Config{
		BizType:       "balloon",
		ActID:         1001,
		RankCode:      periodic.FormatRankCode(1, "balloon", 1001),
		RankPeopleNum: 10,
		OpenTime:      now - int64(time.Hour/time.Millisecond),
		CloseTime:     now + int64(time.Hour/time.Millisecond),
		GameEndTime:   now + int64(time.Hour/time.Millisecond),
	}
	svc, err := m.registerEngine(context.Background(), 1, "balloon", cfg)
	if err != nil {
		t.Fatalf("registerEngine: %v", err)
	}

	const userID = int64(70001)
	if _, err := svc.UpsertScore(context.Background(), userID, 100, now, nil); err != nil {
		t.Fatalf("UpsertScore: %v", err)
	}
	if entries := m.memberIndex.Lookup(1, userID); len(entries) == 0 {
		t.Fatal("用例前提不成立：UpsertScore 后成员索引中应有该用户的条目")
	}

	bizKey := NewGameBizKey(1, "balloon", 1001).String()
	if bizKey != "g1_balloon:1001" {
		t.Fatalf("bizKey 格式假设已变化：%s", bizKey)
	}
	m.handleDeleteEvent(bizKey)

	if left := m.memberIndex.Lookup(1, userID); len(left) != 0 {
		t.Fatalf("删除事件处理后成员索引仍残留 %+v ⇒ 索引清理失效（bizType 解析错误未修复）", left)
	}
}
