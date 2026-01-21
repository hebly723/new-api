package logger

import (
	"context"
	"encoding/json"
	"fmt"
	"io"
	"log"
	"net/http"
	"os"
	"path/filepath"
	"sync"
	"time"

	"github.com/IBM/sarama"
	"github.com/QuantumNous/new-api/common"
	"github.com/QuantumNous/new-api/setting/operation_setting"

	"github.com/bytedance/gopkg/util/gopool"
	"github.com/gin-gonic/gin"
)

const (
	loggerINFO  = "INFO"
	loggerWarn  = "WARN"
	loggerError = "ERR"
	loggerDebug = "DEBUG"
)

const maxLogCount = 1000000

var logCount int
var setupLogLock sync.Mutex
var setupLogWorking bool

func SetupLogger() {
	defer func() {
		setupLogWorking = false
	}()
	if *common.LogDir != "" {
		ok := setupLogLock.TryLock()
		if !ok {
			log.Println("setup log is already working")
			return
		}
		defer func() {
			setupLogLock.Unlock()
		}()
		logPath := filepath.Join(*common.LogDir, fmt.Sprintf("oneapi-%s.log", time.Now().Format("20060102150405")))
		fd, err := os.OpenFile(logPath, os.O_APPEND|os.O_CREATE|os.O_WRONLY, 0644)
		if err != nil {
			log.Fatal("failed to open log file")
		}
		gin.DefaultWriter = io.MultiWriter(os.Stdout, fd)
		gin.DefaultErrorWriter = io.MultiWriter(os.Stderr, fd)
	}
}

func LogInfo(ctx context.Context, msg string) {
	logHelper(ctx, loggerINFO, msg)
}

func LogWarn(ctx context.Context, msg string) {
	logHelper(ctx, loggerWarn, msg)
}

func LogError(ctx context.Context, msg string) {
	logHelper(ctx, loggerError, msg)
}

func LogDebug(ctx context.Context, msg string, args ...any) {
	if common.DebugEnabled {
		if len(args) > 0 {
			msg = fmt.Sprintf(msg, args...)
		}
		logHelper(ctx, loggerDebug, msg)
	}
}

func logHelper(ctx context.Context, level string, msg string) {
	writer := gin.DefaultErrorWriter
	if level == loggerINFO {
		writer = gin.DefaultWriter
	}
	id := ctx.Value(common.RequestIdKey)
	if id == nil {
		id = "SYSTEM"
	}
	now := time.Now()
	_, _ = fmt.Fprintf(writer, "[%s] %v | %s | %s \n", level, now.Format("2006/01/02 - 15:04:05"), id, msg)
	logCount++ // we don't need accurate count, so no lock here
	if logCount > maxLogCount && !setupLogWorking {
		logCount = 0
		setupLogWorking = true
		gopool.Go(func() {
			SetupLogger()
		})
	}
}

func LogQuota(quota int) string {
	// 新逻辑：根据额度展示类型输出
	q := float64(quota)
	switch operation_setting.GetQuotaDisplayType() {
	case operation_setting.QuotaDisplayTypeCNY:
		usd := q / common.QuotaPerUnit
		cny := usd * operation_setting.USDExchangeRate
		return fmt.Sprintf("¥%.6f 额度", cny)
	case operation_setting.QuotaDisplayTypeCustom:
		usd := q / common.QuotaPerUnit
		rate := operation_setting.GetGeneralSetting().CustomCurrencyExchangeRate
		symbol := operation_setting.GetGeneralSetting().CustomCurrencySymbol
		if symbol == "" {
			symbol = "¤"
		}
		if rate <= 0 {
			rate = 1
		}
		v := usd * rate
		return fmt.Sprintf("%s%.6f 额度", symbol, v)
	case operation_setting.QuotaDisplayTypeTokens:
		return fmt.Sprintf("%d 点额度", quota)
	default: // USD
		return fmt.Sprintf("＄%.6f 额度", q/common.QuotaPerUnit)
	}
}

func FormatQuota(quota int) string {
	q := float64(quota)
	switch operation_setting.GetQuotaDisplayType() {
	case operation_setting.QuotaDisplayTypeCNY:
		usd := q / common.QuotaPerUnit
		cny := usd * operation_setting.USDExchangeRate
		return fmt.Sprintf("¥%.6f", cny)
	case operation_setting.QuotaDisplayTypeCustom:
		usd := q / common.QuotaPerUnit
		rate := operation_setting.GetGeneralSetting().CustomCurrencyExchangeRate
		symbol := operation_setting.GetGeneralSetting().CustomCurrencySymbol
		if symbol == "" {
			symbol = "¤"
		}
		if rate <= 0 {
			rate = 1
		}
		v := usd * rate
		return fmt.Sprintf("%s%.6f", symbol, v)
	case operation_setting.QuotaDisplayTypeTokens:
		return fmt.Sprintf("%d", quota)
	default:
		return fmt.Sprintf("＄%.6f", q/common.QuotaPerUnit)
	}
}

// LogJson 仅供测试使用 only for test
func LogJson(ctx context.Context, msg string, obj any) {
	jsonStr, err := json.Marshal(obj)
	if err != nil {
		LogError(ctx, fmt.Sprintf("json marshal failed: %s", err.Error()))
		return
	}
	LogDebug(ctx, fmt.Sprintf("%s | %s", msg, string(jsonStr)))
}

// ============================================
// Kafka 全量日志记录（新增）
// ============================================

// LogMessage Kafka 日志消息
type LogMessage struct {
	LogID     string                 `json:"log_id"`
	RequestID string                 `json:"request_id"`
	LogType   string                 `json:"log_type"` // request, response, error
	Timestamp int64                  `json:"timestamp"`
	Data      map[string]interface{} `json:"data"`
	Hostname  string                 `json:"hostname"`
	PodIP     string                 `json:"pod_ip"`
	Namespace string                 `json:"namespace"`
}

// WriteRequestLogKafka 写入请求日志到 Kafka
func WriteRequestLogKafka(c *gin.Context, userID int, tokenID int, modelName string, isStreaming bool, requestBody []byte) string {
	if KafkaProducer == nil {
		return "" // Kafka 未配置，跳过
	}

	logID := generateLogID()
	requestID := c.GetString("request_id")

	// 发送到 Kafka（非阻塞，< 1ms）
	msg := &LogMessage{
		LogID:     logID,
		RequestID:  requestID,
		LogType:   "request",
		Timestamp: time.Now().Unix(),
		Data: map[string]interface{}{
			"user_id":         userID,
			"token_id":        tokenID,
			"model_name":      modelName,
			"request_method":  c.Request.Method,
			"request_path":    c.Request.URL.Path,
			"request_query":   c.Request.URL.RawQuery,
			"request_headers": extractRequestHeaders(c.Request.Header),
			"request_body":    string(requestBody),
			"is_streaming":    isStreaming,
			"user_agent":      c.Request.UserAgent(),
		},
		Hostname:  os.Getenv("HOSTNAME"),
		PodIP:     os.Getenv("POD_IP"),
		Namespace: os.Getenv("POD_NAMESPACE"),
	}

	// 序列化
	data, err := json.Marshal(msg)
	if err != nil {
		log.Printf("failed to marshal log message: %v", err)
		return logID
	}

	// 发送到 Kafka（异步，不阻塞）
	kafkaMsg := &sarama.ProducerMessage{
		Topic:     KafkaProducer.topic,
		Key:       sarama.StringEncoder(msg.LogID),
		Value:     sarama.ByteEncoder(data),
		Timestamp: time.Now(),
	}

	// 异步发送
	gopool.Go(func() {
		if _, _, err := KafkaProducer.producer.SendMessage(kafkaMsg); err != nil {
			log.Printf("failed to send message to kafka: %v", err)
		}
	})

	return logID
}

// WriteResponseLogKafka 写入响应日志到 Kafka
func WriteResponseLogKafka(c *gin.Context, responseBody []byte, durationMs int) {
	if KafkaProducer == nil {
		return
	}

	logID, exists := c.Get("log_id")
	if !exists {
		return
	}

	msg := &LogMessage{
		LogID:     logID.(string),
		RequestID: c.GetString("request_id"),
		LogType:   "response",
		Timestamp: time.Now().Unix(),
		Data: map[string]interface{}{
			"response_status":  c.Writer.Status(),
			"response_headers": extractResponseHeaders(c.Writer.Header()),
			"response_body":    string(responseBody),
			"duration_ms":      durationMs,
		},
		Hostname:  os.Getenv("HOSTNAME"),
		PodIP:     os.Getenv("POD_IP"),
		Namespace: os.Getenv("POD_NAMESPACE"),
	}

	// 序列化
	data, err := json.Marshal(msg)
	if err != nil {
		log.Printf("failed to marshal log message: %v", err)
		return
	}

	// 发送到 Kafka（异步，不阻塞）
	kafkaMsg := &sarama.ProducerMessage{
		Topic:     KafkaProducer.topic,
		Key:       sarama.StringEncoder(msg.LogID),
		Value:     sarama.ByteEncoder(data),
		Timestamp: time.Now(),
	}

	gopool.Go(func() {
		if _, _, err := KafkaProducer.producer.SendMessage(kafkaMsg); err != nil {
			log.Printf("failed to send message to kafka: %v", err)
		}
	})
}

// WriteErrorLogKafka 写入错误日志到 Kafka
func WriteErrorLogKafka(c *gin.Context, errCode string, errMsg string) {
	if KafkaProducer == nil {
		return
	}

	logID, exists := c.Get("log_id")
	if !exists {
		return
	}

	msg := &LogMessage{
		LogID:     logID.(string),
		RequestID: c.GetString("request_id"),
		LogType:   "error",
		Timestamp: time.Now().Unix(),
		Data: map[string]interface{}{
			"error_code":    errCode,
			"error_message": errMsg,
		},
		Hostname:  os.Getenv("HOSTNAME"),
		PodIP:     os.Getenv("POD_IP"),
		Namespace: os.Getenv("POD_NAMESPACE"),
	}

	// 序列化
	data, err := json.Marshal(msg)
	if err != nil {
		log.Printf("failed to marshal log message: %v", err)
		return
	}

	kafkaMsg := &sarama.ProducerMessage{
		Topic:     KafkaProducer.topic,
		Key:       sarama.StringEncoder(msg.LogID),
		Value:     sarama.ByteEncoder(data),
		Timestamp: time.Now(),
	}

	gopool.Go(func() {
		if _, _, err := KafkaProducer.producer.SendMessage(kafkaMsg); err != nil {
			log.Printf("failed to send message to kafka: %v", err)
		}
	})
}

// extractRequestHeaders 提取请求头
func extractRequestHeaders(header map[string][]string) map[string]string {
	headers := make(map[string]string)
	for key, values := range header {
		if len(values) == 1 {
			headers[key] = values[0]
		} else {
			joined := ""
			for i, v := range values {
				if i > 0 {
					joined += ", "
				}
				joined += v
			}
			headers[key] = joined
		}
	}
	return headers
}

// extractResponseHeaders 提取响应头
func extractResponseHeaders(header http.Header) map[string]string {
	headers := make(map[string]string)
	for key, values := range header {
		if len(values) == 1 {
			headers[key] = values[0]
		} else {
			joined := ""
			for i, v := range values {
				if i > 0 {
					joined += ", "
				}
				joined += v
			}
			headers[key] = joined
		}
	}
	return headers
}

// generateLogID 生成日志ID
func generateLogID() string {
	return fmt.Sprintf("log_%s_%s",
		time.Now().Format("20060102150405"),
		common.GetRandomString(8),
	)
}
