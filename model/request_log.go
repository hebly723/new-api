package model

import (
	"time"
)

// RequestLog 请求全量日志表
// 用于记录每个请求的完整信息，包括请求体、响应体、头部信息等
type RequestLog struct {
	ID        uint   `json:"id" gorm:"primarykey"`
	LogID     string `json:"log_id" gorm:"index:idx_log_id;unique;size:100"` // 唯一日志ID
	RequestID string `json:"request_id" gorm:"index:idx_request_id;size:100"` // 关联请求ID（可用于链式追踪）

	// 用户信息
	UserID  int    `json:"user_id" gorm:"index:idx_user_id"`
	TokenID int    `json:"token_id" gorm:"index:idx_token_id"`
	Group   string `json:"group" gorm:"index:idx_group;size:50"`

	// 模型信息
	ModelName string `json:"model_name" gorm:"index:idx_model_name;size:100"`

	// 请求信息
	RequestMethod string `json:"request_method" gorm:"size:10"`
	RequestPath   string `json:"request_path" gorm:"size:500"`
	RequestQuery  string `json:"request_query" gorm:"type:text"`
	// 请求头部（JSON格式）
	RequestHeaders string `json:"request_headers" gorm:"type:text"`
	// 请求体内容（小对象直接存储）
	RequestBody string `json:"request_body" gorm:"type:longtext"`
	// 请求体S3路径（大对象）
	RequestBodyS3 string `json:"request_body_s3" gorm:"size:500"`
	// 请求体大小
	RequestBodySize int `json:"request_body_size" gorm:"default:0"`

	// 响应信息
	ResponseStatus int `json:"response_status" gorm:"index:idx_response_status"`
	// 响应头部（JSON格式）
	ResponseHeaders string `json:"response_headers" gorm:"type:text"`
	// 响应体内容（小对象直接存储）
	ResponseBody string `json:"response_body" gorm:"type:longtext"`
	// 响应体S3路径（大对象）
	ResponseBodyS3 string `json:"response_body_s3" gorm:"size:500"`
	// 响应体大小
	ResponseBodySize int `json:"response_body_size" gorm:"default:0"`

	// 流式响应特殊字段
	IsStreaming     bool `json:"is_streaming" gorm:"index:idx_is_streaming;default:false"`
	StreamChunks    int  `json:"stream_chunks" gorm:"default:0"`          // chunk数量
	FirstChunkTime  int64 `json:"first_chunk_time" gorm:"default:0"`     // 首次写入时间（毫秒）
	LastChunkTime   int64 `json:"last_chunk_time" gorm:"default:0"`      // 最后写入时间（毫秒）
	ResponseTruncated bool `json:"response_truncated" gorm:"default:false"` // 响应是否被截断

	// 性能指标
	DurationMs int `json:"duration_ms" gorm:"default:0"` // 请求处理时长（毫秒）

	// Pod 信息（用于集群环境追踪）
	PodName   string `json:"pod_name" gorm:"size:100"`
	PodIP     string `json:"pod_ip" gorm:"size:50"`
	Namespace string `json:"namespace" gorm:"size:50"`

	// 错误信息
	ErrorCode string `json:"error_code" gorm:"size:50"`
	ErrorMsg  string `json:"error_msg" gorm:"type:text"`

	// 时间戳
	CreatedAt time.Time `json:"created_at" gorm:"autoCreateTime;index:idx_created_at"`
	UpdatedAt time.Time `json:"updated_at" gorm:"autoUpdateTime"`
}

// TableName 指定表名
func (RequestLog) TableName() string {
	return "request_logs"
}

// GetRequestLogByID 根据ID获取日志
func GetRequestLogByID(id uint) (*RequestLog, error) {
	var log RequestLog
	err := LOG_DB.Where("id = ?", id).First(&log).Error
	if err != nil {
		return nil, err
	}
	return &log, nil
}

// GetRequestLogByLogID 根据LogID获取日志
func GetRequestLogByLogID(logID string) (*RequestLog, error) {
	var log RequestLog
	err := LOG_DB.Where("log_id = ?", logID).First(&log).Error
	if err != nil {
		return nil, err
	}
	return &log, nil
}

// GetRequestLogsByUserID 根据用户ID获取日志列表
func GetRequestLogsByUserID(userID int, offset, limit int) ([]*RequestLog, int64, error) {
	var logs []*RequestLog
	var total int64

	// 计算总数
	if err := LOG_DB.Model(&RequestLog{}).Where("user_id = ?", userID).Count(&total).Error; err != nil {
		return nil, 0, err
	}

	// 分页查询
	if err := LOG_DB.Where("user_id = ?", userID).
		Order("created_at DESC").
		Limit(limit).
		Offset(offset).
		Find(&logs).Error; err != nil {
		return nil, 0, err
	}

	return logs, total, nil
}

// GetRequestLogsByTokenID 根据TokenID获取日志列表
func GetRequestLogsByTokenID(tokenID int, offset, limit int) ([]*RequestLog, int64, error) {
	var logs []*RequestLog
	var total int64

	// 计算总数
	if err := LOG_DB.Model(&RequestLog{}).Where("token_id = ?", tokenID).Count(&total).Error; err != nil {
		return nil, 0, err
	}

	// 分页查询
	if err := LOG_DB.Where("token_id = ?", tokenID).
		Order("created_at DESC").
		Limit(limit).
		Offset(offset).
		Find(&logs).Error; err != nil {
		return nil, 0, err
	}

	return logs, total, nil
}

// SearchRequestLogs 高级查询日志
type RequestLogQueryParams struct {
	UserID       int    `json:"user_id"`
	TokenID      int    `json:"token_id"`
	ModelName    string `json:"model_name"`
	IsStreaming  *bool  `json:"is_streaming"`
	StartTime    string `json:"start_time"`
	EndTime      string `json:"end_time"`
	MinDuration  int    `json:"min_duration"`
	MaxDuration  int    `json:"max_duration"`
	ErrorCode    string `json:"error_code"`
	ResponseStatus int  `json:"response_status"`
	Offset       int    `json:"offset"`
	Limit        int    `json:"limit"`
}

func SearchRequestLogs(params RequestLogQueryParams) ([]*RequestLog, int64, error) {
	var logs []*RequestLog
	var total int64

	query := LOG_DB.Model(&RequestLog{})

	// 用户过滤
	if params.UserID != 0 {
		query = query.Where("user_id = ?", params.UserID)
	}

	// Token过滤
	if params.TokenID != 0 {
		query = query.Where("token_id = ?", params.TokenID)
	}

	// 模型过滤
	if params.ModelName != "" {
		query = query.Where("model_name LIKE ?", "%"+params.ModelName+"%")
	}

	// 流式过滤
	if params.IsStreaming != nil {
		query = query.Where("is_streaming = ?", *params.IsStreaming)
	}

	// 时间范围过滤
	if params.StartTime != "" {
		if startTime, err := time.Parse(time.RFC3339, params.StartTime); err == nil {
			query = query.Where("created_at >= ?", startTime)
		}
	}
	if params.EndTime != "" {
		if endTime, err := time.Parse(time.RFC3339, params.EndTime); err == nil {
			query = query.Where("created_at <= ?", endTime)
		}
	}

	// 时长过滤
	if params.MinDuration > 0 {
		query = query.Where("duration_ms >= ?", params.MinDuration)
	}
	if params.MaxDuration > 0 {
		query = query.Where("duration_ms <= ?", params.MaxDuration)
	}

	// 错误代码过滤
	if params.ErrorCode != "" {
		query = query.Where("error_code = ?", params.ErrorCode)
	}

	// 响应状态过滤
	if params.ResponseStatus != 0 {
		query = query.Where("response_status = ?", params.ResponseStatus)
	}

	// 计算总数
	if err := query.Count(&total).Error; err != nil {
		return nil, 0, err
	}

	// 分页查询
	if err := query.Order("created_at DESC").
		Limit(params.Limit).
		Offset(params.Offset).
		Find(&logs).Error; err != nil {
		return nil, 0, err
	}

	return logs, total, nil
}

// DeleteRequestLogsByTimeRange 根据时间范围删除日志
func DeleteRequestLogsByTimeRange(startTime, endTime time.Time) (int64, error) {
	result := LOG_DB.Where("created_at >= ? AND created_at <= ?", startTime, endTime).Delete(&RequestLog{})
	if result.Error != nil {
		return 0, result.Error
	}
	return result.RowsAffected, nil
}

// DeleteRequestLogsBeforeTime 删除指定时间之前的日志
func DeleteRequestLogsBeforeTime(beforeTime time.Time) (int64, error) {
	result := LOG_DB.Where("created_at < ?", beforeTime).Delete(&RequestLog{})
	if result.Error != nil {
		return 0, result.Error
	}
	return result.RowsAffected, nil
}

// GetRequestLogStats 获取日志统计信息
type RequestLogStats struct {
	TotalRequests    int64   `json:"total_requests"`
	StreamingCount   int64   `json:"streaming_count"`
	NonStreamingCount int64  `json:"non_streaming_count"`
	ErrorCount       int64   `json:"error_count"`
	AvgDurationMs    float64 `json:"avg_duration_ms"`
	AvgResponseSize  float64 `json:"avg_response_size"`
}

func GetRequestLogStats(startTime, endTime time.Time) (*RequestLogStats, error) {
	stats := &RequestLogStats{}

	query := LOG_DB.Model(&RequestLog{})
	if !startTime.IsZero() {
		query = query.Where("created_at >= ?", startTime)
	}
	if !endTime.IsZero() {
		query = query.Where("created_at <= ?", endTime)
	}

	// 总请求数
	query.Count(&stats.TotalRequests)

	// 流式/非流式计数
	query.Where("is_streaming = ?", true).Count(&stats.StreamingCount)
	query.Where("is_streaming = ?", false).Count(&stats.NonStreamingCount)

	// 错误计数
	query.Where("error_code != ''").Count(&stats.ErrorCount)

	// 平均时长
	var avgDuration float64
	query.Select("AVG(duration_ms)").Where("duration_ms > 0").Scan(&avgDuration)
	stats.AvgDurationMs = avgDuration

	// 平均响应大小
	var avgSize float64
	query.Select("AVG(response_body_size)").Where("response_body_size > 0").Scan(&avgSize)
	stats.AvgResponseSize = avgSize

	return stats, nil
}

// CreateRequestLog 创建日志记录
func CreateRequestLog(log *RequestLog) error {
	return LOG_DB.Create(log).Error
}

// UpdateRequestLogResponse 更新响应信息
func UpdateRequestLogResponse(logID string, responseStatus int, responseHeaders string, responseBody string, responseBodyS3 string, responseBodySize int, durationMs int, streamChunks int, firstChunkTime int64, lastChunkTime int64, truncated bool) error {
	updates := map[string]interface{}{
		"response_status":     responseStatus,
		"response_headers":    responseHeaders,
		"response_body":       responseBody,
		"response_body_s3":    responseBodyS3,
		"response_body_size":  responseBodySize,
		"duration_ms":         durationMs,
		"stream_chunks":       streamChunks,
		"first_chunk_time":    firstChunkTime,
		"last_chunk_time":     lastChunkTime,
		"response_truncated":  truncated,
	}
	return LOG_DB.Model(&RequestLog{}).Where("log_id = ?", logID).Updates(updates).Error
}

// UpdateRequestLogError 更新错误信息
func UpdateRequestLogError(logID string, errorCode string, errorMsg string) error {
	updates := map[string]interface{}{
		"error_code": errorCode,
		"error_msg":  errorMsg,
	}
	return LOG_DB.Model(&RequestLog{}).Where("log_id = ?", logID).Updates(updates).Error
}
