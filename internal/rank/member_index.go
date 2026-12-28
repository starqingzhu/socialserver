package rankservice

import (
	"context"
	"encoding/json"
	"time"

	rediskeys "common/redis"
	goredis "golib/redis"
	"golib/zaplog"
)

type MemberIndex struct {
	rdb     *goredis.Redis
	ttl     time.Duration // 0 = no expiry
	entries map[int64][]MemberEntry
}

func NewMemberIndex(rdb *goredis.Redis, ttl time.Duration) *MemberIndex {
	return &MemberIndex{
		rdb:     rdb,
		ttl:     ttl,
		entries: make(map[int64][]MemberEntry),
	}
}

// memberEntryJSON 是 Redis 中成员索引条目的序列化形式。
// 原为 "{bizType}:{actID}:{groupID}" 冒号拼接——bizType 隐含"不含冒号"的约定，脆弱；
// 改为显式 JSON 字段（G3）。
type memberEntryJSON struct {
	BizType string `json:"bizType"`
	ActID   int32  `json:"actId"`
	GroupID int32  `json:"groupId"`
}

func encodeMemberEntry(e MemberEntry) string {
	data, _ := json.Marshal(memberEntryJSON{
		BizType: string(e.BizType),
		ActID:   e.ActID,
		GroupID: e.GroupID,
	})
	return string(data)
}

// decodeMemberEntry 只接受 JSON 格式（对旧版冒号格式的兼容已删除：生产无旧格式数据）。
func decodeMemberEntry(s string) (MemberEntry, bool) {
	var j memberEntryJSON
	if err := json.Unmarshal([]byte(s), &j); err != nil || j.BizType == "" {
		return MemberEntry{}, false
	}
	return MemberEntry{BizType: BizType(j.BizType), ActID: j.ActID, GroupID: j.GroupID}, true
}

func (idx *MemberIndex) Track(gameId int32, userID int64, entry MemberEntry) {
	if idx.rdb != nil {
		key := rediskeys.GetGameRankMemberIndexKey(gameId, userID)
		// SAdd + Expire 合并进一次 pipeline：Track 在玩家首次入榜的热路径上，
		// 原实现 2 次独立往返。
		ctx := context.Background()
		pipe := idx.rdb.Pipeline()
		pipe.SAdd(ctx, key, encodeMemberEntry(entry))
		if idx.ttl > 0 {
			pipe.Expire(ctx, key, idx.ttl)
		}
		if _, err := pipe.Exec(ctx); err != nil {
			zaplog.LoggerSugar.Warnf("rank: member index track user=%d gameId=%d: %v", userID, gameId, err)
		}
		return
	}
	for _, existing := range idx.entries[userID] {
		if existing == entry {
			return
		}
	}
	idx.entries[userID] = append(idx.entries[userID], entry)
}

// TrackBatch 批量写入成员索引（P4）：冷启动 ensureLoaded 会把全量成员逐个回调 onMemberJoin，
// 原实现每成员一次 SAdd+Expire 往返；这里按 chunk 合并进 pipeline，把 N 次往返压到 N/512。
func (idx *MemberIndex) TrackBatch(gameId int32, entries map[int64]MemberEntry) {
	if idx.rdb == nil {
		for userID, entry := range entries {
			idx.Track(gameId, userID, entry)
		}
		return
	}
	if len(entries) == 0 {
		return
	}
	ctx := context.Background()
	pipe := idx.rdb.Pipeline()
	pending := 0
	flush := func() {
		if pending == 0 {
			return
		}
		if _, err := pipe.Exec(ctx); err != nil {
			zaplog.LoggerSugar.Warnf("rank: member index track batch gameId=%d size=%d: %v", gameId, pending, err)
		}
		pipe = idx.rdb.Pipeline()
		pending = 0
	}
	for userID, entry := range entries {
		key := rediskeys.GetGameRankMemberIndexKey(gameId, userID)
		pipe.SAdd(ctx, key, encodeMemberEntry(entry))
		if idx.ttl > 0 {
			pipe.Expire(ctx, key, idx.ttl)
		}
		pending++
		if pending >= removeUserEntriesChunk {
			flush()
		}
	}
	flush()
}

func (idx *MemberIndex) Lookup(gameId int32, userID int64) []MemberEntry {
	if idx.rdb != nil {
		raw, err := idx.rdb.SMembers(rediskeys.GetGameRankMemberIndexKey(gameId, userID))
		if err != nil || len(raw) == 0 {
			return nil
		}
		result := make([]MemberEntry, 0, len(raw))
		for _, s := range raw {
			if e, ok := decodeMemberEntry(s); ok {
				result = append(result, e)
			}
		}
		return result
	}
	src := idx.entries[userID]
	if len(src) == 0 {
		return nil
	}
	dst := make([]MemberEntry, len(src))
	copy(dst, src)
	return dst
}

func (idx *MemberIndex) LookupByBizType(gameId int32, userID int64, bizType BizType) []MemberEntry {
	all := idx.Lookup(gameId, userID)
	var result []MemberEntry
	for _, e := range all {
		if e.BizType == bizType {
			result = append(result, e)
		}
	}
	return result
}

// removeUserEntriesChunk 是 RemoveUserEntries 的 pipeline 分块大小。
// 取 512：足够把往返次数压掉两个数量级，又不会让单次 pipeline 的命令数大到
// 内存/网络包体积失控（每用户 key 不同，无法合并成一条 SRem，只能靠 pipeline 降往返）。
const removeUserEntriesChunk = 512

// RemoveUserEntries 从 Redis 中批量移除指定活动下所有成员的索引条目。
// members 为 userID → groupID 映射，与 balloon.Service.GetAllMembers() 返回值对应。
//
// 每用户一个独立 key，因此无法合并成一条 SRem；改为按 removeUserEntriesChunk 分块走
// pipeline，10 万成员从 10 万次往返降到约 200 次（待办 G-d2）。
// 用 context.Background() 与 golib 包装方法内部一致：清理路径本就是 best-effort，
// 不因调用方 ctx 取消而半途停下——分块之间停下来只会留下更难解释的中间态。
func (idx *MemberIndex) RemoveUserEntries(gameId int32, bizType BizType, actID int32, members map[int64]int32) {
	if idx.rdb == nil || len(members) == 0 {
		return
	}
	ctx := context.Background()
	pipe := idx.rdb.Pipeline()
	pending := 0
	flush := func() {
		if pending == 0 {
			return
		}
		if _, err := pipe.Exec(ctx); err != nil {
			zaplog.LoggerSugar.Warnf("rank member index: remove %d entries bizType=%s actID=%d: %v",
				pending, bizType, actID, err)
		}
		pipe = idx.rdb.Pipeline()
		pending = 0
	}
	for userID, groupID := range members {
		entry := encodeMemberEntry(MemberEntry{BizType: bizType, ActID: actID, GroupID: groupID})
		pipe.SRem(ctx, rediskeys.GetGameRankMemberIndexKey(gameId, userID), entry)
		pending++
		if pending >= removeUserEntriesChunk {
			flush()
		}
	}
	flush()
}
