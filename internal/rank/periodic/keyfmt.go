package periodic

import (
	"fmt"
	"strconv"
	"strings"
)

// FormatLogicalKey 返回逻辑活动的 map 键格式 "g{gameId}_{bizType}:{actID}"。
func FormatLogicalKey(gameId int32, bizType string, actID int32) string {
	return fmt.Sprintf("g%d_%s:%d", gameId, bizType, actID)
}

// FormatRankCode 生成榜单定义的唯一标识（rank:def 的 Redis Key 组成部分）。
func FormatRankCode(gameId int32, bizType string, actID int32) string {
	return fmt.Sprintf("g%d_%s_score_%d", gameId, bizType, actID)
}

// FormatBizId 生成业务分组 ID（engine.Store 的 Redis Key 前缀组成部分）。
func FormatBizId(gameId int32, bizType string, actID int32) string {
	return fmt.Sprintf("g%d_%s_%d", gameId, bizType, actID)
}

// FormatRoundBizId 生成周期子轮次的业务分组 ID。
func FormatRoundBizId(gameId int32, bizType string, actID, round int32) string {
	return FormatBizId(gameId, bizType, actID) + "_" + RoundScope(round)
}

// FormatRankName 生成榜单展示名称。
func FormatRankName(gameId int32, bizType string, actID int32) string {
	return fmt.Sprintf("g%d_%s_rank_%d", gameId, bizType, actID)
}

// RoundScope 返回第 round 轮在引擎配置中的通用作用域后缀（"r{N}"）。
// 引擎不解析该值，只把它拼到 BizId 尾部："{bizType}_{actID}_r{N}"。
func RoundScope(round int32) string {
	return fmt.Sprintf("r%d", round)
}

// ParseRoundScope 解析 RoundScope 生成的轮次作用域；非轮次格式返回 (0, false)。
func ParseRoundScope(scope string) (int32, bool) {
	if !strings.HasPrefix(scope, "r") || len(scope) < 2 {
		return 0, false
	}
	n, err := strconv.ParseInt(scope[1:], 10, 32)
	if err != nil || n <= 0 {
		return 0, false
	}
	return int32(n), true
}
