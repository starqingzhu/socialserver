package engine

import (
	"sync"
	"testing"
	"time"
)

// TestServiceConfigConcurrentAccess 是数据竞争回归测试，**必须在 -race 下运行**。
// 覆盖此前与 UpdateConfig（持写锁）并发构成数据竞争的全部锁外读取：
//   - GetConfig 整 struct 拷贝（含 slice header）——handler/GM/periodic 路径
//   - canUpdateScore/stateAt——UpsertScore 抢写锁**之前**的状态判断
//   - hasFiller/effectiveSettleAt——Tick（s.mu 之外）
//   - robotDriver.findTier/robotAvatarInfo——机器人 tick 路径（裸 map 读 vs 整表替换）
//
// 修复前 race detector 会报告 WARNING: DATA RACE；修复后必须干净通过。
func TestServiceConfigConcurrentAccess(t *testing.T) {
	svc, err := NewService(&fakeTickCacheRankService{}, Config{
		RankCode:      "race_score_1",
		RankPeopleNum: 10,
		OpenTime:      1000,
		CloseTime:     2000,
		GameEndTime:   1500,
	}, nil, nil)
	if err != nil {
		t.Fatalf("NewService: %v", err)
	}

	var wg sync.WaitGroup

	// 写方：模拟配置文件热加载（Manager.refreshServiceConfigs 每 30s 驱动一次 UpdateConfig）。
	wg.Add(1)
	go func() {
		defer wg.Done()
		for i := 0; i < 300; i++ {
			svc.UpdateConfig(Config{
				OpenTime:    int64(1000 + i),
				CloseTime:   int64(2000 + i),
				GameEndTime: int64(1500 + i),
				RobotTiers:  []RobotTierCfg{{TierID: 1, Num: 5, MaxToken: 1000}},
				RobotInfos:  []RobotInfoEntry{{InfoID: 1, Name: "r1"}},
			})
		}
	}()

	// 读方 1：handler/GM 路径的 GetConfig。
	wg.Add(1)
	go func() {
		defer wg.Done()
		for i := 0; i < 1000; i++ {
			_ = svc.GetConfig()
		}
	}()

	// 读方 2：UpsertScore/Tick 的状态判断（在抢写锁之前调用）。
	wg.Add(1)
	go func() {
		defer wg.Done()
		now := time.Now().UnixMilli()
		for i := 0; i < 1000; i++ {
			_ = svc.canUpdateScore(now)
			_ = svc.stateAt(now)
			_ = svc.hasFiller()
			_ = svc.effectiveSettleAt()
		}
	}()

	// 读方 3：机器人 tick 路径（robotDriver.tickGroupRobots 无锁读取 tier/info）。
	rd := svc.filler.(*robotDriver)
	wg.Add(1)
	go func() {
		defer wg.Done()
		r := &robotState{MemberID: -1, InfoID: 1}
		for i := 0; i < 1000; i++ {
			_ = rd.findTier(1)
			rd.robotAvatarInfo(r)
		}
	}()

	wg.Wait()
}
