package controller

import (
	"net/http"
	"strconv"
	"time"

	"github.com/QuantumNous/new-api/common"
	"github.com/QuantumNous/new-api/model"

	"github.com/gin-gonic/gin"
)

func GetAllLogs(c *gin.Context) {
	pageInfo := common.GetPageQuery(c)
	logType, _ := strconv.Atoi(c.Query("type"))
	startTimestamp, _ := strconv.ParseInt(c.Query("start_timestamp"), 10, 64)
	endTimestamp, _ := strconv.ParseInt(c.Query("end_timestamp"), 10, 64)
	username := c.Query("username")
	tokenName := c.Query("token_name")
	modelName := c.Query("model_name")
	channel, _ := strconv.Atoi(c.Query("channel"))
	group := c.Query("group")
	logs, total, err := model.GetAllLogs(logType, startTimestamp, endTimestamp, modelName, username, tokenName, pageInfo.GetStartIdx(), pageInfo.GetPageSize(), channel, group)
	if err != nil {
		common.ApiError(c, err)
		return
	}
	pageInfo.SetTotal(int(total))
	pageInfo.SetItems(logs)
	common.ApiSuccess(c, pageInfo)
	return
}

func GetUserLogs(c *gin.Context) {
	pageInfo := common.GetPageQuery(c)
	userId := c.GetInt("id")
	logType, _ := strconv.Atoi(c.Query("type"))
	startTimestamp, _ := strconv.ParseInt(c.Query("start_timestamp"), 10, 64)
	endTimestamp, _ := strconv.ParseInt(c.Query("end_timestamp"), 10, 64)
	tokenName := c.Query("token_name")
	modelName := c.Query("model_name")
	group := c.Query("group")
	logs, total, err := model.GetUserLogs(userId, logType, startTimestamp, endTimestamp, modelName, tokenName, pageInfo.GetStartIdx(), pageInfo.GetPageSize(), group)
	if err != nil {
		common.ApiError(c, err)
		return
	}
	pageInfo.SetTotal(int(total))
	pageInfo.SetItems(logs)
	common.ApiSuccess(c, pageInfo)
	return
}

func SearchAllLogs(c *gin.Context) {
	keyword := c.Query("keyword")
	logs, err := model.SearchAllLogs(keyword)
	if err != nil {
		common.ApiError(c, err)
		return
	}
	c.JSON(http.StatusOK, gin.H{
		"success": true,
		"message": "",
		"data":    logs,
	})
	return
}

func SearchUserLogs(c *gin.Context) {
	keyword := c.Query("keyword")
	userId := c.GetInt("id")
	logs, err := model.SearchUserLogs(userId, keyword)
	if err != nil {
		common.ApiError(c, err)
		return
	}
	c.JSON(http.StatusOK, gin.H{
		"success": true,
		"message": "",
		"data":    logs,
	})
	return
}

func GetLogByKey(c *gin.Context) {
	key := c.Query("key")
	logs, err := model.GetLogByKey(key)
	if err != nil {
		c.JSON(200, gin.H{
			"success": false,
			"message": err.Error(),
		})
		return
	}
	c.JSON(200, gin.H{
		"success": true,
		"message": "",
		"data":    logs,
	})
}

func GetLogsStat(c *gin.Context) {
	logType, _ := strconv.Atoi(c.Query("type"))
	startTimestamp, _ := strconv.ParseInt(c.Query("start_timestamp"), 10, 64)
	endTimestamp, _ := strconv.ParseInt(c.Query("end_timestamp"), 10, 64)
	tokenName := c.Query("token_name")
	username := c.Query("username")
	modelName := c.Query("model_name")
	channel, _ := strconv.Atoi(c.Query("channel"))
	group := c.Query("group")
	stat := model.SumUsedQuota(logType, startTimestamp, endTimestamp, modelName, username, tokenName, channel, group)
	//tokenNum := model.SumUsedToken(logType, startTimestamp, endTimestamp, modelName, username, "")
	c.JSON(http.StatusOK, gin.H{
		"success": true,
		"message": "",
		"data": gin.H{
			"quota": stat.Quota,
			"rpm":   stat.Rpm,
			"tpm":   stat.Tpm,
		},
	})
	return
}

func GetLogsSelfStat(c *gin.Context) {
	username := c.GetString("username")
	logType, _ := strconv.Atoi(c.Query("type"))
	startTimestamp, _ := strconv.ParseInt(c.Query("start_timestamp"), 10, 64)
	endTimestamp, _ := strconv.ParseInt(c.Query("end_timestamp"), 10, 64)
	tokenName := c.Query("token_name")
	modelName := c.Query("model_name")
	channel, _ := strconv.Atoi(c.Query("channel"))
	group := c.Query("group")
	quotaNum := model.SumUsedQuota(logType, startTimestamp, endTimestamp, modelName, username, tokenName, channel, group)
	//tokenNum := model.SumUsedToken(logType, startTimestamp, endTimestamp, modelName, username, tokenName)
	c.JSON(200, gin.H{
		"success": true,
		"message": "",
		"data": gin.H{
			"quota": quotaNum.Quota,
			"rpm":   quotaNum.Rpm,
			"tpm":   quotaNum.Tpm,
			//"token": tokenNum,
		},
	})
	return
}

func DeleteHistoryLogs(c *gin.Context) {
	targetTimestamp, _ := strconv.ParseInt(c.Query("target_timestamp"), 10, 64)
	if targetTimestamp == 0 {
		c.JSON(http.StatusOK, gin.H{
			"success": false,
			"message": "target timestamp is required",
		})
		return
	}
	count, err := model.DeleteOldLog(c.Request.Context(), targetTimestamp, 100)
	if err != nil {
		common.ApiError(c, err)
		return
	}
	c.JSON(http.StatusOK, gin.H{
		"success": true,
		"message": "",
		"data":    count,
	})
	return
}

// ========== RequestLog 相关 API ==========

// GetRequestLogByLogID 根据log_id获取请求日志
func GetRequestLogByLogID(c *gin.Context) {
	logID := c.Query("log_id")
	if logID == "" {
		c.JSON(http.StatusOK, gin.H{
			"success": false,
			"message": "log_id is required",
		})
		return
	}

	log, err := model.GetRequestLogByLogID(logID)
	if err != nil {
		common.ApiError(c, err)
		return
	}

	c.JSON(http.StatusOK, gin.H{
		"success": true,
		"message": "",
		"data":    log,
	})
}

// GetRequestLogsByUser 获取当前用户的请求日志列表
func GetRequestLogsByUser(c *gin.Context) {
	pageInfo := common.GetPageQuery(c)
	userId := c.GetInt("id")

	logs, total, err := model.GetRequestLogsByUserID(userId, pageInfo.GetStartIdx(), pageInfo.GetPageSize())
	if err != nil {
		common.ApiError(c, err)
		return
	}

	pageInfo.SetTotal(int(total))
	pageInfo.SetItems(logs)
	common.ApiSuccess(c, pageInfo)
}

// GetRequestLogsByAdmin 管理员获取请求日志列表
func GetRequestLogsByAdmin(c *gin.Context) {
	pageInfo := common.GetPageQuery(c)

	// 解析查询参数
	var params model.RequestLogQueryParams
	params.Limit = pageInfo.GetPageSize()
	params.Offset = pageInfo.GetStartIdx()

	if userID, err := strconv.Atoi(c.Query("user_id")); err == nil {
		params.UserID = userID
	}
	if tokenID, err := strconv.Atoi(c.Query("token_id")); err == nil {
		params.TokenID = tokenID
	}
	params.ModelName = c.Query("model_name")
	if isStreaming := c.Query("is_streaming"); isStreaming != "" {
		if boolVal, err := strconv.ParseBool(isStreaming); err == nil {
			params.IsStreaming = &boolVal
		}
	}
	params.StartTime = c.Query("start_time")
	params.EndTime = c.Query("end_time")
	if minDuration, err := strconv.Atoi(c.Query("min_duration")); err == nil {
		params.MinDuration = minDuration
	}
	if maxDuration, err := strconv.Atoi(c.Query("max_duration")); err == nil {
		params.MaxDuration = maxDuration
	}
	params.ErrorCode = c.Query("error_code")
	if status, err := strconv.Atoi(c.Query("response_status")); err == nil {
		params.ResponseStatus = status
	}

	logs, total, err := model.SearchRequestLogs(params)
	if err != nil {
		common.ApiError(c, err)
		return
	}

	pageInfo.SetTotal(int(total))
	pageInfo.SetItems(logs)
	common.ApiSuccess(c, pageInfo)
}

// GetRequestLogStats 获取请求日志统计信息
func GetRequestLogStats(c *gin.Context) {
	startTimeStr := c.Query("start_time")
	endTimeStr := c.Query("end_time")

	var startTime, endTime time.Time
	var err error

	if startTimeStr != "" {
		startTime, err = time.Parse(time.RFC3339, startTimeStr)
		if err != nil {
			c.JSON(http.StatusOK, gin.H{
				"success": false,
				"message": "invalid start_time format, use RFC3339",
			})
			return
		}
	}
	if endTimeStr != "" {
		endTime, err = time.Parse(time.RFC3339, endTimeStr)
		if err != nil {
			c.JSON(http.StatusOK, gin.H{
				"success": false,
				"message": "invalid end_time format, use RFC3339",
			})
			return
		}
	}

	stats, err := model.GetRequestLogStats(startTime, endTime)
	if err != nil {
		common.ApiError(c, err)
		return
	}

	c.JSON(http.StatusOK, gin.H{
		"success": true,
		"message": "",
		"data":    stats,
	})
}

// DeleteRequestLogs 删除请求日志
func DeleteRequestLogs(c *gin.Context) {
	startTimeStr := c.Query("start_time")
	endTimeStr := c.Query("end_time")
	beforeTimeStr := c.Query("before_time")

	var count int64
	var err error

	if beforeTimeStr != "" {
		beforeTime, parseErr := time.Parse(time.RFC3339, beforeTimeStr)
		if parseErr != nil {
			c.JSON(http.StatusOK, gin.H{
				"success": false,
				"message": "invalid before_time format, use RFC3339",
			})
			return
		}
		count, err = model.DeleteRequestLogsBeforeTime(beforeTime)
	} else if startTimeStr != "" && endTimeStr != "" {
		startTime, parseErr1 := time.Parse(time.RFC3339, startTimeStr)
		endTime, parseErr2 := time.Parse(time.RFC3339, endTimeStr)
		if parseErr1 != nil || parseErr2 != nil {
			c.JSON(http.StatusOK, gin.H{
				"success": false,
				"message": "invalid start_time or end_time format, use RFC3339",
			})
			return
		}
		count, err = model.DeleteRequestLogsByTimeRange(startTime, endTime)
	} else {
		c.JSON(http.StatusOK, gin.H{
			"success": false,
			"message": "please provide either before_time or (start_time and end_time)",
		})
		return
	}

	if err != nil {
		common.ApiError(c, err)
		return
	}

	c.JSON(http.StatusOK, gin.H{
		"success": true,
		"message": "",
		"data":    count,
	})
}
