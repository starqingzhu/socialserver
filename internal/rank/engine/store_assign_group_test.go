package engine

import (
	"encoding/json"
	"fmt"
	"sync"
	"testing"

	rediskeys "common/redis"
	goredis "golib/redis"

	"github.com/alicebob/miniredis/v2"
)

func newAssignTestStore(t *testing.T, mr *miniredis.Miniredis, bizId string) *Store {
	t.Helper()
	rdb := goredis.NewRedis(&goredis.RedisConfig{RedisAddrs: []string{mr.Addr()}})
	if rdb == nil {
		t.Fatalf("NewRedis returned nil for addr %s", mr.Addr())
	}
	return NewStore(rdb, nil, bizId, nil)
}

// TestAssignGroupBasicFlow 验证 Lua 分配的基础语义：新成员建组、同组填充到上限、
// 超限自动建组、人满置 full、重复分配幂等返回现组。
func TestAssignGroupBasicFlow(t *testing.T) {
	mr := miniredis.RunT(t)
	st := newAssignTestStore(t, mr, "g1_balloon_1001")
	const rankCode = "g1_balloon_score_1001"

	// 首个成员：新建组 1
	gid, isNew, groupJSON, _, err := st.AssignGroup(rankCode, 101, 2)
	if err != nil {
		t.Fatalf("AssignGroup first: %v", err)
	}
	if !isNew || gid != 1 {
		t.Fatalf("首个成员应新建组 1：gid=%d isNew=%v", gid, isNew)
	}
	var g Group
	if err := jsonUnmarshal(groupJSON, &g); err != nil {
		t.Fatalf("groupJSON 解析: %v", err)
	}
	if g.InstanceID != "g1_balloon_score_1001:g1_balloon_1001:group_1" {
		t.Fatalf("instanceId 拼接错误: %s", g.InstanceID)
	}

	// 第二个成员：填入组 1（达到 cap=2）
	gid2, isNew2, _, _, _ := st.AssignGroup(rankCode, 102, 2)
	if !isNew2 || gid2 != 1 {
		t.Fatalf("第二个成员应填入组 1：gid=%d", gid2)
	}

	// 组 1 已满：再来的成员进新建的组 2
	gid3, isNew3, _, _, _ := st.AssignGroup(rankCode, 103, 2)
	if !isNew3 || gid3 != 2 {
		t.Fatalf("组 1 满后应新建组 2：gid=%d", gid3)
	}

	// 验证组 1 已满（full）且 realCount=2
	g1 := st.mustGroup(t, 1)
	if g1.State != GroupStateFull || g1.RealCount != 2 {
		t.Fatalf("组 1 应为 full/realCount=2，实际 state=%s real=%d", g1.State, g1.RealCount)
	}
	g2 := st.mustGroup(t, 2)
	if g2.State != GroupStateOpen || g2.RealCount != 1 {
		t.Fatalf("组 2 应为 open/realCount=1，实际 state=%s real=%d", g2.State, g2.RealCount)
	}

	// 重复分配同一用户：幂等返回现组，isNew=false
	gidAgain, isNewAgain, _, _, err := st.AssignGroup(rankCode, 101, 2)
	if err != nil {
		t.Fatalf("AssignGroup repeat: %v", err)
	}
	if isNewAgain || gidAgain != 1 {
		t.Fatalf("重复分配应返回现组且 isNew=false：gid=%d isNew=%v", gidAgain, isNewAgain)
	}
	// 幂等不能重复计数
	if g1 := st.mustGroup(t, 1); g1.RealCount != 2 {
		t.Fatalf("幂等分配重复计数：realCount=%d", g1.RealCount)
	}
}

// TestAssignGroupCounterResetCorrection 验证 nextGroupID 重计修正：
// Redis meta 计数器被清理（HINCRBY 从 1 重计）时，新组号必须与现有最大组号比对，避免冲突。
func TestAssignGroupCounterResetCorrection(t *testing.T) {
	mr := miniredis.RunT(t)
	st := newAssignTestStore(t, mr, "g1_egg_1002")
	const rankCode = "g1_egg_score_1002"

	// 建两个组（cap=1，每个成员一个组）
	for uid := int64(201); uid <= 202; uid++ {
		if _, isNew, _, _, err := st.AssignGroup(rankCode, uid, 1); err != nil || !isNew {
			t.Fatalf("建组 uid=%d: isNew=%v err=%v", uid, isNew, err)
		}
	}
	// 模拟 Redis 被清理：删掉 meta 计数器
	mr.Del(rediskeys.GetRankMetaKey("g1_egg_1002"))

	// 下一个成员必须分配到组 3（而非与组 1/2 冲突的组 1）
	gid, _, _, _, err := st.AssignGroup(rankCode, 203, 1)
	if err != nil {
		t.Fatalf("AssignGroup after counter reset: %v", err)
	}
	if gid != 3 {
		t.Fatalf("计数器重计后未修正：期望组 3，实际组 %d", gid)
	}
}

// TestAssignGroupConcurrent 验证多 goroutine 并发分配的计数正确性：
// N 个不同用户并发分配，全部进同一大组，realCount 必须恰好等于 N（无丢失/重复）。
func TestAssignGroupConcurrent(t *testing.T) {
	mr := miniredis.RunT(t)
	st := newAssignTestStore(t, mr, "g1_camper_1003")
	const rankCode = "g1_camper_score_1003"

	const n = 64
	var wg sync.WaitGroup
	errs := make([]error, n)
	for i := 0; i < n; i++ {
		wg.Add(1)
		go func(uid int64) {
			defer wg.Done()
			_, _, _, _, errs[uid-301] = st.AssignGroup(rankCode, uid, 1000)
		}(int64(301 + i))
	}
	wg.Wait()
	for i, err := range errs {
		if err != nil {
			t.Fatalf("uid=%d assign: %v", 301+i, err)
		}
	}

	g1 := st.mustGroup(t, 1)
	if g1.RealCount != n {
		t.Fatalf("并发分配计数错误：期望 %d，实际 %d", n, g1.RealCount)
	}
}

// mustGroup 从 Redis 读取指定分组的最新 JSON。
func (st *Store) mustGroup(t *testing.T, groupID int32) Group {
	t.Helper()
	raw, err := st.rdb.HGet(rediskeys.GetRankGroupsKey(st.bizId), fmt.Sprintf("%d", groupID))
	if err != nil {
		t.Fatalf("HGet group %d: %v", groupID, err)
	}
	var g Group
	if err := jsonUnmarshal(raw, &g); err != nil {
		t.Fatalf("group %d JSON: %v", groupID, err)
	}
	return g
}

func jsonUnmarshal(s string, v interface{}) error {
	return json.Unmarshal([]byte(s), v)
}
