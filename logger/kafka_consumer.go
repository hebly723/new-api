// package: logger/kafka_consumer.go
package logger

import (
	"context"
	"encoding/json"
	"fmt"
	"os"
	"sync"
	"time"

	"github.com/IBM/sarama"
	"github.com/pkg/errors"
	"go.uber.org/zap"
	"gorm.io/gorm"
)

// LogConsumer Kafka 消费者
type LogConsumer struct {
	consumer sarama.ConsumerGroup
	handler  *ConsumerHandler
	topic    string
	groupID  string
	logger   *zap.Logger
	ctx      context.Context
	cancel   context.CancelFunc
	wg       sync.WaitGroup
	config   *ConsumerConfig
}

// ConsumerConfig 消费者配置
type ConsumerConfig struct {
	Brokers        []string
	Topic          string
	GroupID        string
	InitialOffset  int64
	BatchSize      int
	BatchTimeout   time.Duration
	CommitInterval time.Duration
}

// ConsumerLogDB 日志数据库连接（由主程序设置）
var ConsumerLogDB *gorm.DB

// SetConsumerLogDB 设置日志数据库连接
func SetConsumerLogDB(db *gorm.DB) {
	ConsumerLogDB = db
}

// InitLogConsumer 初始化 Kafka 消费者
func InitLogConsumer(config *ConsumerConfig) (*LogConsumer, error) {
	// 从环境变量读取配置（如果 config 为空）
	if config == nil {
		config = &ConsumerConfig{
			Brokers:        []string{os.Getenv("KAFKA_BROKERS")},
			Topic:          os.Getenv("KAFKA_TOPIC"),
			GroupID:        os.Getenv("KAFKA_CONSUMER_GROUP"),
			BatchSize:      100,
			BatchTimeout:   1 * time.Second,
			CommitInterval: 5 * time.Second,
		}
	}

	// Kafka 配置
	saramaConfig := sarama.NewConfig()
	saramaConfig.Consumer.Group.Rebalance.Strategy = sarama.BalanceStrategyRoundRobin
	saramaConfig.Consumer.Offsets.Initial = sarama.OffsetOldest
	saramaConfig.Consumer.Offsets.CommitInterval = config.CommitInterval

	// 创建消费者组
	consumer, err := sarama.NewConsumerGroup(config.Brokers, config.GroupID, saramaConfig)
	if err != nil {
		return nil, errors.Wrap(err, "failed to create consumer group")
	}

	ctx, cancel := context.WithCancel(context.Background())

	// 创建处理器
	handler := &ConsumerHandler{
		batchSize:    config.BatchSize,
		batchTimeout: config.BatchTimeout,
		logger:       zap.L(),
	}

	return &LogConsumer{
		consumer: consumer,
		handler:  handler,
		topic:    config.Topic,
		groupID:  config.GroupID,
		logger:   zap.L(),
		ctx:      ctx,
		cancel:   cancel,
		config:   config,
	}, nil
}

// Start 启动消费者
func (c *LogConsumer) Start() error {
	c.wg.Add(1)
	go func() {
		defer c.wg.Done()
		for {
			if err := c.consumer.Consume(c.ctx, []string{c.topic}, c.handler); err != nil {
				if err == sarama.ErrClosedConsumerGroup {
					c.logger.Info("consumer closed")
					return
				}
				c.logger.Error("consumer error", zap.Error(err))
				time.Sleep(5 * time.Second)
			}

			if c.ctx.Err() != nil {
				return
			}
		}
	}()

	c.logger.Info("log consumer started",
		zap.String("topic", c.topic),
		zap.String("group", c.groupID),
	)

	return nil
}

// Stop 停止消费者
func (c *LogConsumer) Stop() {
	c.cancel()
	c.wg.Wait()
	c.consumer.Close()
}

// ConsumerHandler 消费者处理器
type ConsumerHandler struct {
	batchSize    int
	batchTimeout time.Duration
	logger       *zap.Logger
	mu           sync.Mutex
	buffer       []*LogMessage
}

// Setup 会话开始时调用
func (h *ConsumerHandler) Setup(sarama.ConsumerGroupSession) error {
	h.logger.Info("consumer session setup")
	return nil
}

// Cleanup 会话结束时调用
func (h *ConsumerHandler) Cleanup(sarama.ConsumerGroupSession) error {
	h.logger.Info("consumer session cleanup")
	return nil
}

// ConsumeClaim 消费消息
func (h *ConsumerHandler) ConsumeClaim(session sarama.ConsumerGroupSession, claim sarama.ConsumerGroupClaim) error {
	h.mu.Lock()
	h.buffer = make([]*LogMessage, 0, h.batchSize)
	h.mu.Unlock()

	timer := time.NewTimer(h.batchTimeout)
	defer timer.Stop()

	for {
		select {
		case msg, ok := <-claim.Messages():
			if !ok {
				// 通道关闭，处理剩余批次
				h.processBatch()
				return nil
			}

			// 解析消息
			var logMsg LogMessage
			if err := json.Unmarshal(msg.Value, &logMsg); err != nil {
				h.logger.Error("failed to unmarshal message",
					zap.Error(err),
					zap.String("value", string(msg.Value)),
				)
				session.MarkMessage(msg, "")
				continue
			}

			// 添加到批次
			h.mu.Lock()
			h.buffer = append(h.buffer, &logMsg)
			session.MarkMessage(msg, logMsg.LogID)

			// 达到批次大小，立即处理
			if len(h.buffer) >= h.batchSize {
				h.mu.Unlock()
				h.processBatch()
				timer.Reset(h.batchTimeout)
			} else {
				h.mu.Unlock()
			}

		case <-timer.C:
			// 超时，处理当前批次
			h.processBatch()
			timer.Reset(h.batchTimeout)

		case <-session.Context().Done():
			// 会话结束，处理剩余批次
			h.processBatch()
			return nil
		}
	}
}

// processBatch 处理一批日志
func (h *ConsumerHandler) processBatch() {
	h.mu.Lock()
	if len(h.buffer) == 0 {
		h.mu.Unlock()
		return
	}

	// 复制 buffer 并清空
	messages := make([]*LogMessage, len(h.buffer))
	copy(messages, h.buffer)
	h.buffer = h.buffer[:0]
	h.mu.Unlock()

	h.logger.Info("processing batch",
		zap.Int("size", len(messages)),
	)

	// 分类处理
	requests := make([]map[string]interface{}, 0)
	responses := make(map[string]map[string]interface{})

	for _, msg := range messages {
		if msg.LogType == "request" {
			// 创建请求日志记录
			req := h.createRequestMap(msg)
			requests = append(requests, req)
		} else if msg.LogType == "response" {
			resp := h.createResponseMap(msg)
			responses[msg.LogID] = resp
		}
	}

	// 批量插入请求日志
	if len(requests) > 0 {
		if err := h.batchInsertRequests(requests); err != nil {
			h.logger.Error("failed to insert requests", zap.Error(err))
		}
	}

	// 批量更新响应日志
	if len(responses) > 0 {
		if err := h.batchUpdateResponses(responses); err != nil {
			h.logger.Error("failed to update responses", zap.Error(err))
		}
	}

	h.logger.Info("batch processed",
		zap.Int("requests", len(requests)),
		zap.Int("responses", len(responses)),
	)
}

// createRequestMap 从 LogMessage 创建请求日志 map
func (h *ConsumerHandler) createRequestMap(msg *LogMessage) map[string]interface{} {
	req := map[string]interface{}{
		"log_id":            msg.LogID,
		"request_id":        msg.RequestID,
		"user_id":           msg.Data["user_id"],
		"token_id":          msg.Data["token_id"],
		"model_name":        msg.Data["model_name"],
		"request_method":    msg.Data["request_method"],
		"request_path":      msg.Data["request_path"],
		"request_query":     msg.Data["request_query"],
		"request_headers":   msg.Data["request_headers"],
		"is_streaming":      msg.Data["is_streaming"],
		"user_agent":        msg.Data["user_agent"],
		"created_at":        time.Unix(msg.Timestamp, 0),
	}

	// 处理 request_body：检查是否需要上传到S3
	if requestBody, ok := msg.Data["request_body"].(string); ok {
		bodySize := len(requestBody)
		if S3Client != nil && S3Client.ShouldUseS3(bodySize) {
			// 上传到S3
			s3Key, size, err := S3Client.UploadRequestBody(context.Background(), msg.LogID, []byte(requestBody))
			if err != nil {
				h.logger.Error("failed to upload request body to s3",
					zap.String("log_id", msg.LogID),
					zap.Error(err),
				)
				// 失败时仍存储在数据库（截断）
				req["request_body"] = truncateString(requestBody, 10000)
			} else {
				req["request_body_s3"] = s3Key
				req["request_body_size"] = size
			}
		} else {
			// 小于阈值，直接存数据库
			req["request_body"] = requestBody
			req["request_body_size"] = bodySize
		}
	}

	// 添加 Pod 元数据
	if msg.Hostname != "" {
		req["pod_name"] = msg.Hostname
	}
	if msg.PodIP != "" {
		req["pod_ip"] = msg.PodIP
	}
	if msg.Namespace != "" {
		req["namespace"] = msg.Namespace
	}

	return req
}

// createResponseMap 从 LogMessage 创建响应日志 map
func (h *ConsumerHandler) createResponseMap(msg *LogMessage) map[string]interface{} {
	resp := map[string]interface{}{
		"log_id":          msg.LogID,
		"response_status": msg.Data["response_status"],
		"response_headers": msg.Data["response_headers"],
		"duration_ms":     msg.Data["duration_ms"],
		"updated_at":      time.Unix(msg.Timestamp, 0),
	}

	// 处理 response_body：检查是否需要上传到S3
	if responseBody, ok := msg.Data["response_body"].(string); ok {
		bodySize := len(responseBody)
		if S3Client != nil && S3Client.ShouldUseS3(bodySize) {
			// 上传到S3
			s3Key, size, err := S3Client.UploadResponseBody(context.Background(), msg.LogID, []byte(responseBody))
			if err != nil {
				h.logger.Error("failed to upload response body to s3",
					zap.String("log_id", msg.LogID),
					zap.Error(err),
				)
				// 失败时仍存储在数据库（截断）
				resp["response_body"] = truncateString(responseBody, 10000)
			} else {
				resp["response_body_s3"] = s3Key
				resp["response_body_size"] = size
			}
		} else {
			// 小于阈值，直接存数据库
			resp["response_body"] = responseBody
			resp["response_body_size"] = bodySize
		}
	}

	return resp
}

// truncateString 截断字符串
func truncateString(s string, maxLen int) string {
	if len(s) <= maxLen {
		return s
	}
	return s[:maxLen] + "... (truncated)"
}

// batchInsertRequests 批量插入请求日志
func (h *ConsumerHandler) batchInsertRequests(logs []map[string]interface{}) error {
	if len(logs) == 0 {
		return nil
	}

	// 批量插入（100条/批）
	batchSize := 100
	for i := 0; i < len(logs); i += batchSize {
		end := i + batchSize
		if end > len(logs) {
			end = len(logs)
		}

		batch := logs[i:end]
		if err := ConsumerLogDB.Table("request_logs").CreateInBatches(batch, batchSize).Error; err != nil {
			return fmt.Errorf("batch insert failed: %w", err)
		}
	}

	return nil
}

// batchUpdateResponses 批量更新响应日志
func (h *ConsumerHandler) batchUpdateResponses(logs map[string]map[string]interface{}) error {
	if len(logs) == 0 {
		return nil
	}

	// 批量更新（使用事务）
	return ConsumerLogDB.Transaction(func(tx *gorm.DB) error {
		for logID, data := range logs {
			if err := tx.Table("request_logs").
				Where("log_id = ?", logID).
				Updates(data).Error; err != nil {
				return err
			}
		}
		return nil
	})
}
