package engine

import (
	"context"
	"fmt"
	"sync/atomic"

	"common/rank"
	"golib/zaplog"
)

// robotDriver 是 FillerDriver 的机器人实现：按 RobotRank.json 的档位配置生成负 memberID
// 的虚拟玩家，以逐 tick 随机游走模拟真实竞争。所有机器人专属逻辑（生成/推进/档位查找/
// 展示信息）都在本文件，engine.Service 不再出现 "robot" 概念。
//
// 通用软缓存（分组列表/机器人列表/榜一分数）仍是 Service 的资产（tickGroups/tickRobots/
// tickGroupScores），本驱动通过 svc 调用。
type robotDriver struct {
	svc *Service

	// tierMap/infoMap 由 ConfigChanged 整体替换，供 findTier/robotAvatarInfo
	// 在 tick 路径上无锁 O(1) 查找（第 12 条）。裸 map 的替换与并发读构成数据竞争，
	// 必须用 atomic.Value。
	tierMap atomic.Value // 实际类型 map[int32]*RobotTierCfg
	infoMap atomic.Value // 实际类型 map[int64]*RobotInfoEntry
}

// newRobotDriver 装配机器人驱动并从当前配置预建查找表。
func newRobotDriver(svc *Service) *robotDriver {
	d := &robotDriver{svc: svc}
	d.ConfigChanged(svc.config.RobotTiers, svc.config.RobotInfos)
	return d
}

// Enabled 等价于原 Service.hasRobots()：两个配置均非空才生成机器人。
// buildRobotLookupMaps 只在切片非空时 Store 映射，因此两个映射均非 nil 恰好等价于原判断。
func (d *robotDriver) Enabled() bool {
	return d.tierMap.Load() != nil && d.infoMap.Load() != nil
}

// ConfigChanged 整体替换 tier/info 查找表。空切片表示该项未变更，保留旧映射
// （与 UpdateConfig 过滤零值的语义一致）。
func (d *robotDriver) ConfigChanged(tiers []RobotTierCfg, infos []RobotInfoEntry) {
	if len(tiers) > 0 {
		m := make(map[int32]*RobotTierCfg, len(tiers))
		for i := range tiers {
			m[tiers[i].TierID] = &tiers[i]
		}
		d.tierMap.Store(m)
	}
	if len(infos) > 0 {
		m := make(map[int64]*RobotInfoEntry, len(infos))
		for i := range infos {
			m[infos[i].InfoID] = &infos[i]
		}
		d.infoMap.Store(m)
	}
}

// findTier 在配置中查找指定档次，未找到时返回 nil。
func (d *robotDriver) findTier(tierID int32) *RobotTierCfg {
	if v := d.tierMap.Load(); v != nil {
		return v.(map[int32]*RobotTierCfg)[tierID]
	}
	return nil
}

// robotAvatarInfo 根据机器人状态构造正确的 AvatarInfo：userId 使用负数 memberID。
func (d *robotDriver) robotAvatarInfo(robot *robotState) *rank.AvatarInfo {
	if v := d.infoMap.Load(); v != nil {
		if info, ok := v.(map[int64]*RobotInfoEntry)[robot.InfoID]; ok {
			return &rank.AvatarInfo{
				UserId: robot.MemberID,
				Name:   info.Name,
				Avatar: info.Avatar,
				Frame:  info.Frame,
			}
		}
	}
	return &rank.AvatarInfo{UserId: robot.MemberID}
}

// Spawn 为指定分组生成机器人并持久化到 Redis。
// 若距玩法结束时间不足任意一档 LockTokenTime，则跳过该档机器人的生成。
func (d *robotDriver) Spawn(ctx context.Context, groupID int32, capacity int32, now int64) error {
	s := d.svc
	// 先在读锁内快照需要的配置引用：本函数在 s.mu 之外运行（由 UpsertScore 解锁后调用），
	// 而 UpdateConfig 会持写锁替换 RobotTiers/RobotInfos 切片——直接读 s.config 是数据竞争。
	// tierMap/infoMap 本身是 atomic.Value 可无锁读，但 buildRobotSpawnPlan/pickRobotInfo
	// 遍历的是 s.config 里的切片，这里统一用读锁拷出引用（本路径每组只走一次，非热路径）。
	s.mu.RLock()
	tiers := s.config.RobotTiers
	robotInfos := s.config.RobotInfos
	gameEndTime := s.config.GameEndTime
	s.mu.RUnlock()

	plan := buildRobotSpawnPlan(tiers, capacity)
	if len(plan) == 0 {
		return nil
	}

	instanceID := s.groupInstanceID(groupID)
	if _, err := s.ensureGroupInstance(ctx, instanceID, groupID, now); err != nil {
		return fmt.Errorf("ensure group instance: %w", err)
	}

	// 多节点：直接从 Redis 读取已用 InfoID，避免内存缓存跨节点不一致。
	usedInfoIDs, _ := s.store.LoadUsedInfoIDs(groupID)
	if usedInfoIDs == nil {
		usedInfoIDs = make(map[int64]struct{})
	}

	// 多节点：从 Redis 已有机器人推算下一个 robotIndex，避免并发 spawn 生成重复 MemberID。
	// 逆向公式：index = -(MemberID) - groupID*stride
	existingRobots, _ := s.store.LoadRobots(groupID)
	var robotIndex int32
	for _, r := range existingRobots {
		idx := int32(-r.MemberID - int64(groupID)*robotIDGroupStride)
		if idx > robotIndex {
			robotIndex = idx
		}
	}
	var scoreItems []rank.RankScoreItem
	var newRobots []*robotState

	for _, entry := range plan {
		tier := d.findTier(entry.TierID)
		if tier == nil {
			continue
		}
		// 距玩法结束时间不足 LockTokenTime，不初始化该档机器人
		if gameEndTime > 0 && gameEndTime-now <= tier.LockTokenTimeMs {
			continue
		}
		for i := int32(0); i < entry.Count; i++ {
			robotIndex++
			info, ok := pickRobotInfo(robotInfos, usedInfoIDs)
			if !ok {
				break
			}
			usedInfoIDs[info.InfoID] = struct{}{}

			memberID := robotMemberID(groupID, robotIndex)
			initScore := initRobotScore(tier.DefaultTokenMin, tier.DefaultTokenMax)
			if initScore > tier.MaxToken {
				initScore = tier.MaxToken
			}

			newRobots = append(newRobots, &robotState{
				MemberID:   memberID,
				TierID:     tier.TierID,
				InfoID:     info.InfoID,
				Score:      initScore,
				LastGrowAt: now,
			})
			scoreItems = append(scoreItems, rank.RankScoreItem{
				MemberId:  memberID,
				Score:     initScore,
				AtTime:    now,
				EnterTime: now,
				AvatarInfo: &rank.AvatarInfo{
					UserId: memberID,
					Name:   info.Name,
					Avatar: info.Avatar,
					Frame:  info.Frame,
				},
			})
		}
	}

	if len(scoreItems) == 0 {
		return nil
	}
	if err := s.rankService.BatchUpsertScore(ctx, instanceID, scoreItems); err != nil {
		return fmt.Errorf("write robot scores: %w", err)
	}

	_ = s.store.SaveRobots(groupID, newRobots)
	_ = s.store.SaveUsedInfoIDs(groupID, usedInfoIDs)
	// 新机器人不在 tickRobots 的缓存快照里；立即失效该分组的缓存，
	// 让下一次 tick 而不是等 tickGroupsCacheTTL 到期才感知它们（第 02 条）。
	s.invalidateRobotsCache(groupID)

	zaplog.LoggerSugar.Infof("rank engine: spawned %d robots for group %d (bizType=%s)", len(newRobots), groupID, s.config.BizType)
	return nil
}

// TickAll 推进所有活跃分组内机器人的积分增长。
// 多节点：分布锁只保证同一秒内单节点执行，但持锁节点可能换手，因此分组列表/机器人状态
// 都走带有效期的软缓存（TTL≈2s）而不是内存永久缓存，未命中时回源 Redis（第 02 条）。
func (d *robotDriver) TickAll(ctx context.Context, nowMs int64) {
	s := d.svc
	groups, ok := s.tickGroups()
	if !ok || len(groups) == 0 {
		// Redis 不可用时回退到内存缓存
		s.mu.Lock()
		s.ensureLoaded()
		groups = make([]*Group, len(s.groups))
		copy(groups, s.groups)
		s.mu.Unlock()
	}

	type groupEntry struct {
		groupID    int32
		instanceID string
	}
	var targets []groupEntry
	for _, g := range groups {
		if g == nil || g.State == GroupStateSettled {
			continue
		}
		targets = append(targets, groupEntry{groupID: g.GroupID, instanceID: g.InstanceID})
	}

	for _, t := range targets {
		robots, ok := s.tickRobots(t.groupID)
		if !ok || len(robots) == 0 {
			continue
		}
		d.tickGroupRobots(ctx, t.groupID, t.instanceID, robots, nowMs)
	}
}

// tickGroupRobots 推进单个分组内所有机器人的积分并持久化变更。
func (d *robotDriver) tickGroupRobots(ctx context.Context, groupID int32, instanceID string, robots []*robotState, nowMs int64) {
	s := d.svc
	// 取组内全员榜单（含机器人）的榜一分数，用于计算增长目标分；走 2s Cache-Aside，
	// 覆盖第 02 条中唯一未被 groups/robots 缓存覆盖的 Range(0,-1) 全量读。
	scores, ok := s.tickGroupScores(ctx, groupID, instanceID)
	if !ok {
		return
	}
	firstScore := scores.firstScore
	realFirstScore := scores.realFirstScore

	var updates []rank.RankScoreItem
	var changed []*robotState
	gameEnd := s.gameEndTime.Load() // 原子副本：本函数在 s.mu 之外运行
	for _, robot := range robots {
		tier := d.findTier(robot.TierID)
		if tier == nil {
			continue
		}
		oldScore := robot.Score
		oldPending := robot.PendingScore
		oldLastGrowAt := robot.LastGrowAt
		newScore := tickRobotScore(robot, tier, firstScore, realFirstScore, nowMs, gameEnd)
		scoreChanged := newScore != oldScore
		stateChanged := scoreChanged || robot.PendingScore != oldPending || robot.LastGrowAt != oldLastGrowAt
		if stateChanged {
			changed = append(changed, robot)
		}
		if scoreChanged {
			updates = append(updates, rank.RankScoreItem{
				MemberId:   robot.MemberID,
				Score:      newScore,
				AtTime:     nowMs,
				AvatarInfo: d.robotAvatarInfo(robot),
			})
		}
	}
	if len(updates) > 0 {
		if err := s.rankService.BatchUpsertScore(ctx, instanceID, updates); err != nil {
			zaplog.LoggerSugar.Warnf("rank engine: tick robots for group %d failed: %v", groupID, err)
			return
		}
	}
	if len(changed) > 0 {
		_ = s.store.SaveRobots(groupID, changed)
	}
}
