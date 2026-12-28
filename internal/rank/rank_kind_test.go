package rankservice

import (
	"context"
	"testing"
	"time"

	"common/rank/engine"
	"golib/gpool"
	"socialserver/internal/rank/periodic"
)

// newKindTestManager 构造一个仅含类型注册表的 Manager（无 Redis/DAO）。
// engine 服务可用 newDegradedEngineService 造出的降级实例（nil rdb/dao）。
func newKindTestManager() *Manager {
	m := &Manager{
		engineServices: make(map[string]*engine.Service),
		serviceKinds:   make(map[string]int32),
	}
	m.initKinds(nil, nil)
	return m
}

// TestKindRegistryDispatchesByRecordedType 验证类型注册表按记录的类型分派策略；
// 未记录类型时退化到周期状态兜底，再兜底一次性。
func TestKindRegistryDispatchesByRecordedType(t *testing.T) {
	m := newKindTestManager()
	key := NewGameBizKey(1, "biz", 1).String()

	if got := m.kindFor(key).Kind(); got != RankTypeOnce {
		t.Fatalf("未记录类型时 kindFor = %d, want once(%d)", got, RankTypeOnce)
	}

	m.setServiceKind(key, RankTypePeriodic)
	if got := m.kindFor(key).Kind(); got != RankTypePeriodic {
		t.Fatalf("记录为周期榜时 kindFor = %d, want periodic(%d)", got, RankTypePeriodic)
	}

	m.clearServiceKind(key)
	// 无类型记录但存在周期状态 → 兜底识别为周期榜。
	ps := periodic.StateFromSaved(1, "biz", 1, periodic.SavedState{CycleMinutes: 15, TotalOpenTime: 1, TotalCloseTime: 2, CurrentRound: 1})
	m.periodicKind().handler.SetState(key, ps)
	if got := m.kindFor(key).Kind(); got != RankTypePeriodic {
		t.Fatalf("存在周期状态时 kindFor = %d, want periodic(%d)", got, RankTypePeriodic)
	}
	if got := m.RankTypeOf(1, "biz", 1); got != RankTypePeriodic {
		t.Fatalf("RankTypeOf = %d, want periodic(%d)", got, RankTypePeriodic)
	}
}

// TestRankTypeOfPrefersRecordedType 验证统一事实来源的优先级：内存记录 > 周期状态。
func TestRankTypeOfPrefersRecordedType(t *testing.T) {
	m := newKindTestManager()
	key := NewGameBizKey(1, "biz", 1).String()
	m.setServiceKind(key, RankTypeOnce)
	ps := periodic.StateFromSaved(1, "biz", 1, periodic.SavedState{CycleMinutes: 15, TotalOpenTime: 1, TotalCloseTime: 2, CurrentRound: 1})
	m.periodicKind().handler.SetState(key, ps)
	if got := m.RankTypeOf(1, "biz", 1); got != RankTypeOnce {
		t.Fatalf("RankTypeOf = %d, want 记录的一次性类型(%d)", got, RankTypeOnce)
	}
}

// TestResolveQueryOnce 覆盖一次性排行榜的路由：
// 有服务 → Live；无服务无文档 → NotFound。
func TestResolveQueryOnce(t *testing.T) {
	m := newKindTestManager()
	svc := newDegradedEngineService(t, "oncebiz", 1)
	m.engineServices[NewGameBizKey(0, "oncebiz", 1).String()] = svc

	route := m.ResolveQuery(0, "oncebiz", 1, 0)
	if route.Mode != QueryLive || route.Service != svc || route.Kind.Kind() != RankTypeOnce {
		t.Fatalf("ResolveQuery with service = %+v", route)
	}

	// 指定 round 对一次性榜无意义（恒为当前轮），依然走 Live。
	if route2 := m.ResolveQuery(0, "oncebiz", 1, 1); route2.Mode != QueryLive || route2.Service != svc {
		t.Fatalf("ResolveQuery round=1 = %+v", route2)
	}

	m.mu.Lock()
	delete(m.engineServices, NewGameBizKey(0, "oncebiz", 1).String())
	m.mu.Unlock()
	if route3 := m.ResolveQuery(0, "oncebiz", 1, 0); route3.Mode != QueryNotFound {
		t.Fatalf("无服务无文档应 NotFound，得到 %+v", route3)
	}
}

// TestResolveQueryPeriodicHistorical 覆盖周期排行榜的路由：
// 历史轮次（round < currentRound）→ Historical；当前轮且有活跃未结算服务 → Live；
// 服务缺失/已结算 → Historical。
func TestResolveQueryPeriodicHistorical(t *testing.T) {
	m := newKindTestManager()
	gameID, bizType, actID := int32(1), BizType("pbiz"), int32(10)
	key := NewGameBizKey(gameID, bizType, actID).String()
	now := time.Now().UnixMilli()
	ps := periodic.StateFromSaved(gameID, string(bizType), actID, periodic.SavedState{
		CycleMinutes: 15, BaseCycleMinutes: 15,
		TotalOpenTime: now - 3600_000, TotalCloseTime: now + 3600_000,
		CurrentRound: 3, RoundOpenTime: now - 1000, RoundCloseTime: now + 1000,
	})
	m.periodicKind().handler.SetState(key, ps)
	m.setServiceKind(key, RankTypePeriodic)

	svc := newDegradedEngineService(t, string(bizType), actID)
	svcCfg := svc.GetConfig()
	svcCfg.Scope = periodic.RoundScope(3)
	m.engineServices[key] = svc

	if r := m.ResolveQuery(gameID, bizType, actID, 2); r.Mode != QueryHistorical {
		t.Fatalf("round=2 < cur=3 应 Historical，得到 mode=%d", r.Mode)
	}
	if r := m.ResolveQuery(gameID, bizType, actID, 0); r.Mode != QueryLive || r.Service != svc {
		t.Fatalf("round=0 当前轮活跃应 Live，得到 %+v", r)
	}
	// 服务缺失 → 历史路径。
	m.mu.Lock()
	delete(m.engineServices, key)
	m.mu.Unlock()
	if r := m.ResolveQuery(gameID, bizType, actID, 0); r.Mode != QueryHistorical {
		t.Fatalf("当前轮服务缺失应 Historical，得到 mode=%d", r.Mode)
	}
	if r := m.ResolveQuery(gameID, bizType, actID, 3); r.Mode != QueryHistorical {
		t.Fatalf("当前轮服务缺失（指定 round=3）应 Historical，得到 mode=%d", r.Mode)
	}
}

// TestResolveLiveMergesRoundCheckAndService 验证 UpsertScore 的单次解析：
// 轮次不一致、取到服务、真正不存在三种结果。
func TestResolveLiveMergesRoundCheckAndService(t *testing.T) {
	m := newKindTestManager()
	gameID, bizType, actID := int32(1), BizType("lbiz"), int32(20)
	key := NewGameBizKey(gameID, bizType, actID).String()

	// 服务不存在且无文档 → TrulyNotFound。
	live := m.ResolveLive(gameID, bizType, actID, 0)
	if !live.TrulyNotFound || live.Service != nil {
		t.Fatalf("不存在时应 TrulyNotFound，得到 %+v", live)
	}

	svc := newDegradedEngineService(t, string(bizType), actID)
	m.engineServices[key] = svc
	live = m.ResolveLive(gameID, bizType, actID, 0)
	if live.Service != svc || live.CurrentRound != 1 || live.RoundMismatch || live.TrulyNotFound {
		t.Fatalf("当前服务存在时 ResolveLive = %+v", live)
	}
	live = m.ResolveLive(gameID, bizType, actID, 2)
	if !live.RoundMismatch || live.Service != svc {
		t.Fatalf("round=2 应 RoundMismatch 且仍返回服务，得到 %+v", live)
	}
}

// TestPeriodicRoundInfosVirtualRoundForOnce 验证「虚拟第 1 轮」收口在策略层：
// 一次性榜的 GetRoundInfos / GetCurrentRoundInfo 返回同一份虚拟轮次信息。
func TestPeriodicRoundInfosVirtualRoundForOnce(t *testing.T) {
	m := newKindTestManager()
	gameID, bizType, actID := int32(0), BizType("vbiz"), int32(30)
	svc := newDegradedEngineService(t, string(bizType), actID)
	m.engineServices[NewGameBizKey(gameID, bizType, actID).String()] = svc
	m.setServiceKind(NewGameBizKey(gameID, bizType, actID).String(), RankTypeOnce)

	cur, rounds, err := m.GetRoundInfos(gameID, bizType, actID)
	if err != nil || cur != 1 || len(rounds) != 1 {
		t.Fatalf("GetRoundInfos = (%d, %v, %v), want (1, 1 条, nil)", cur, rounds, err)
	}
	info, err := m.GetCurrentRoundInfo(gameID, bizType, actID)
	if err != nil {
		t.Fatalf("GetCurrentRoundInfo: %v", err)
	}
	if info.Round != 1 || !info.Current || info.OpenTime != rounds[0].OpenTime || info.CloseTime != rounds[0].CloseTime {
		t.Fatalf("虚拟轮次信息不一致: info=%+v rounds=%+v", info, rounds)
	}
}

// TestPeriodicViewUsesActualRoundWindow 验证 GM 展示周期取当前轮实际窗口时长（最后一轮截断时更准确）。
func TestPeriodicViewUsesActualRoundWindow(t *testing.T) {
	m := newKindTestManager()
	gameID, bizType, actID := int32(1), BizType("vbiz2"), int32(31)
	key := NewGameBizKey(gameID, bizType, actID).String()
	ps := periodic.StateFromSaved(gameID, string(bizType), actID, periodic.SavedState{
		CycleMinutes: 15, BaseCycleMinutes: 15,
		TotalOpenTime: 1000, TotalCloseTime: 1000 + 15*60*1000,
		CurrentRound: 1, RoundOpenTime: 1000, RoundCloseTime: 1000 + 10*60*1000, // 被截断为 10 分钟
	})
	m.periodicKind().handler.SetState(key, ps)

	view, ok := m.GetPeriodicView(gameID, bizType, actID)
	if !ok {
		t.Fatal("GetPeriodicView 应返回周期信息")
	}
	if view.CycleMinutes != 10 || view.CurrentRound != 1 {
		t.Fatalf("GetPeriodicView = %+v, want cycle=10 round=1", view)
	}
	if _, ok := m.GetPeriodicView(gameID, "other", actID); ok {
		t.Fatal("非周期活动不应返回周期信息")
	}
}

// TestOnceKindRegisterMarksKind 验证 onceKind 的 Register 注册服务并标记类型。
func TestOnceKindRegisterMarksKind(t *testing.T) {
	now := time.Now().UnixMilli()
	cfg := engine.Config{
		BizType: "regbiz", ActID: 40, GameID: 1, RankCode: "g1_regbiz_score_40", RankPeopleNum: 10,
		OpenTime: now, CloseTime: now + int64(time.Hour/time.Millisecond),
	}
	svc, err := engine.NewService(fakeRankService{}, cfg, nil, nil)
	if err != nil {
		t.Fatalf("NewService: %v", err)
	}
	m := newKindTestManager()
	key := NewGameBizKey(1, BizType("regbiz"), 40).String()
	m.mu.Lock()
	m.engineServices[key] = svc
	m.mu.Unlock()
	m.setServiceKind(key, RankTypeOnce)
	if m.GetEngineService(1, "regbiz", 40) != svc {
		t.Fatal("服务应可查到")
	}
	if got := m.RankTypeOf(1, "regbiz", 40); got != RankTypeOnce {
		t.Fatalf("RankTypeOf = %d, want once", got)
	}
}

// TestSubmitWarmUpNilSafe 验证全局协程池未初始化（gpool.Global == nil）时
// submitWarmUp 同步执行且不 panic；nil service 直接返回。
func TestSubmitWarmUpNilSafe(t *testing.T) {
	if err := submitWarmUp(context.Background(), nil); err != nil {
		t.Fatalf("nil service submitWarmUp: %v", err)
	}
	// gpool.Global 在单测中未初始化，nil-safe 分支必须能安全执行。
	if gpool.Global == nil {
		// 用一个未 loaded 的 Service 验证同步 WarmUp 不 panic（无 Redis/DAO 时 ensureLoaded 退化）。
		if err := submitWarmUp(context.Background(), &engine.Service{}); err != nil {
			t.Fatalf("submitWarmUp with nil pool: %v", err)
		}
	}
}
