/**
 * @ Author: sunbin
 * @ Create Time: 2026-11-12
 * @ Description: GM 删除玩家排行榜数据接口
 */

package gm

import (
	"common/defines"
	credis "common/redis"
	"fmt"
	"net/http"
	"strconv"

	rankservice "socialserver/internal/rank"
	goredis "golib/redis"

	"github.com/gin-gonic/gin"
	"golib/zaplog"
)

// DeletePlayerRankDataRequest 删除玩家排行榜数据请求
type DeletePlayerRankDataRequest struct {
	UserId string `json:"userId" binding:"required"` // 用户ID
}

// DeletePlayerRankData 删除指定玩家的所有排行榜数据
func DeletePlayerRankData(ctx *gin.Context) {
	var req DeletePlayerRankDataRequest
	if err := ctx.ShouldBindJSON(&req); err != nil {
		zaplog.LoggerSugar.Errorf("DeletePlayerRankData invalid request: %v", err)
		ctx.JSON(http.StatusBadRequest, gin.H{
			"code": defines.HttpCodeFailed,
			"msg":  fmt.Sprintf("请求参数错误: %v", err),
		})
		return
	}

	userId, err := strconv.ParseInt(req.UserId, 10, 64)
	if err != nil || userId <= 0 {
		ctx.JSON(http.StatusBadRequest, gin.H{
			"code": defines.HttpCodeFailed,
			"msg":  "userId 格式错误",
		})
		return
	}

	manager := rankservice.GetGlobalManager()
	if manager == nil {
		ctx.JSON(http.StatusInternalServerError, gin.H{
			"code": defines.HttpCodeFailed,
			"msg":  "排行榜管理器未初始化",
		})
		return
	}

	// 1. 查询用户参与的所有排行榜
	entries := manager.GetMemberEntries(userId)
	if len(entries) == 0 {
		zaplog.LoggerSugar.Warnf("DeletePlayerRankData: no rank entries found for userId=%d", userId)
	}

	// 2. 逐个移除
	deletedCount := 0
	for _, entry := range entries {
		svc := manager.GetEngineService(entry.BizType, entry.ActID)
		if svc == nil {
			zaplog.LoggerSugar.Warnf("DeletePlayerRankData: engine service not found, bizType=%s, actID=%d",
				entry.BizType, entry.ActID)
			continue
		}
		if err := svc.RemoveMember(userId); err != nil {
			zaplog.LoggerSugar.Errorf("DeletePlayerRankData: remove member failed, userId=%d, bizType=%s, actID=%d, err=%v",
				userId, entry.BizType, entry.ActID, err)
			continue
		}
		deletedCount++
	}

	// 3. 清理成员索引（直接删除该用户的 member_index key；无论 entries 是否为空都执行）
	redisKey := credis.GetRankMemberIndexKey(userId)
	if _, err := goredis.GetRedisCli().Del(redisKey); err != nil {
		zaplog.LoggerSugar.Warnf("DeletePlayerRankData: del member_index key failed, userId=%d, key=%s, err=%v",
			userId, redisKey, err)
	}

	zaplog.LoggerSugar.Infof("DeletePlayerRankData success, userId=%d, entries=%d, deleted=%d",
		userId, len(entries), deletedCount)

	ctx.JSON(http.StatusOK, gin.H{
		"code": defines.HttpCodeSuccess,
		"msg":  "success",
		"data": gin.H{
			"deletedCount": deletedCount,
		},
	})
}
