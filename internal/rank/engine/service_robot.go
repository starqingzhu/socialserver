package engine

import (
	"context"
	"time"
)

// tickGroupsCacheTTL 是 tickAllRobots 专用软缓存（分组列表/机器人列表/榜一分数）的有效期。
// 不能拉长：tickRobotScore 是有状态的逐 tick 随机游走，喂给它越陈旧的状态就越会算错增长节拍
// （第 02 条）。
const tickGroupsCacheTTL = 2 * time.Second

// robotsCacheEntry 是某分组机器人列表的缓存条目。
type robotsCacheEntry struct {
	robots []*robotState
	expiry time.Time
}

// groupScoreCacheEntry 是某分组榜一分数 / 真实玩家榜一分数的缓存条目。
type groupScoreCacheEntry struct {
	firstScore     int64
	realFirstScore int64
	expiry         time.Time
}

// tickGroups 返回本轮需要 tick 的分组列表：命中有效期内的缓存直接返回，
// 未命中则回源 Redis 并回填缓存。仅服务 FillerDriver.TickAll——UpsertScore 路径的
// ensureGroupLocked 必须实时读 Redis 以感知其他节点新建的分组，不得复用此缓存
// （第 02 条 必改-2：缓存必须带有效期，否则本节点永远看不到其他节点新建的分组）。
func (s *Service) tickGroups() ([]*Group, bool) {
	now := time.Now()
	s.cacheMu.RLock()
	if s.groupsCache != nil && now.Before(s.groupsCacheExpiry) {
		groups := s.groupsCache
		s.cacheMu.RUnlock()
		return groups, true
	}
	s.cacheMu.RUnlock()

	groups, err := s.store.LoadGroups()
	if err != nil {
		return nil, false
	}
	s.cacheMu.Lock()
	s.groupsCache = groups
	s.groupsCacheExpiry = now.Add(tickGroupsCacheTTL)
	s.cacheMu.Unlock()
	return groups, true
}

// tickRobots 返回指定分组的机器人列表：命中有效期内的缓存直接返回，未命中则回源 Redis
// 并回填缓存。缓存持有的是 *robotState 指针，tickGroupRobots 对字段的原地修改会
// 直接反映到缓存里，因此不需要在 SaveRobots 之后显式回写（第 02 条）。
func (s *Service) tickRobots(groupID int32) ([]*robotState, bool) {
	now := time.Now()
	s.cacheMu.RLock()
	if e, ok := s.robotsCache[groupID]; ok && now.Before(e.expiry) {
		robots := e.robots
		s.cacheMu.RUnlock()
		return robots, true
	}
	s.cacheMu.RUnlock()

	robots, err := s.store.LoadRobots(groupID)
	if err != nil {
		return nil, false
	}
	s.cacheMu.Lock()
	if s.robotsCache == nil {
		s.robotsCache = make(map[int32]robotsCacheEntry)
	}
	s.robotsCache[groupID] = robotsCacheEntry{robots: robots, expiry: now.Add(tickGroupsCacheTTL)}
	s.cacheMu.Unlock()
	return robots, true
}

// invalidateRobotsCache 清除指定分组的机器人缓存。
// 用于 FillerDriver.Spawn 新增机器人后让下一次 tick 立即感知新机器人，
// 不必等待 tickGroupsCacheTTL 到期。
func (s *Service) invalidateRobotsCache(groupID int32) {
	s.cacheMu.Lock()
	delete(s.robotsCache, groupID)
	s.cacheMu.Unlock()
}

// tickGroupScores 返回分组的榜一分数与真实玩家榜一分数：命中有效期内的缓存直接返回，
// 未命中则调用 Range(0,-1) 回源并回填缓存。把 tickGroupRobots 里唯一未被覆盖的全量读
// 也纳入同一套 Cache-Aside（第 02 条「遗漏的最大一项」，采用"减少读次"方向）——
// ≤2s 的陈旧度只影响 calcGrowTarget 万分比 clamp 的目标分细微扰动，可接受。
func (s *Service) tickGroupScores(ctx context.Context, groupID int32, instanceID string) (groupScoreCacheEntry, bool) {
	now := time.Now()
	s.cacheMu.RLock()
	if e, ok := s.scoreCache[groupID]; ok && now.Before(e.expiry) {
		s.cacheMu.RUnlock()
		return e, true
	}
	s.cacheMu.RUnlock()

	allSnapshots, err := s.rankService.Range(ctx, instanceID, 0, -1)
	if err != nil || len(allSnapshots) == 0 {
		return groupScoreCacheEntry{}, false
	}
	entry := groupScoreCacheEntry{firstScore: allSnapshots[0].Score, expiry: now.Add(tickGroupsCacheTTL)}
	for _, snap := range allSnapshots {
		if !IsRobotMemberID(snap.MemberId) {
			entry.realFirstScore = snap.Score
			break
		}
	}
	s.cacheMu.Lock()
	if s.scoreCache == nil {
		s.scoreCache = make(map[int32]groupScoreCacheEntry)
	}
	s.scoreCache[groupID] = entry
	s.cacheMu.Unlock()
	return entry, true
}
