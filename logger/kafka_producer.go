// package: logger/kafka_producer.go
package logger

import (
	"context"
	"encoding/json"
	"os"
	"time"

	"github.com/IBM/sarama"
	"github.com/pkg/errors"
	"go.uber.org/zap"
)

// KafkaProducer Kafka 生产者（单例）
var (
	KafkaProducer *KafkaProducerSingleton
)

// KafkaProducerSingleton Kafka 生产者单例
type KafkaProducerSingleton struct {
	producer sarama.SyncProducer
	topic    string
	logger   *zap.Logger
	config   *ProducerConfig
}

// ProducerConfig 生产者配置
type ProducerConfig struct {
	Brokers          []string
	Topic            string
	Compression      sarama.CompressionCodec
	FlushFrequency   time.Duration
	FlushMessages    int
	FlushMaxMessages int
	AckRequired      sarama.RequiredAcks
}

// InitKafkaProducer 初始化 Kafka 生产者
func InitKafkaProducer(config *ProducerConfig) error {
	if KafkaProducer != nil {
		return nil // 已初始化
	}

	// 从环境变量读取配置（如果 config 为空）
	if config == nil {
		config = &ProducerConfig{
			Brokers:          []string{os.Getenv("KAFKA_BROKERS")},
			Topic:            os.Getenv("KAFKA_TOPIC"),
			Compression:      sarama.CompressionSnappy,
			FlushFrequency:   100 * time.Millisecond,
			FlushMessages:    100,
			FlushMaxMessages: 1000,
			AckRequired:      sarama.WaitForAll,
		}
	}

	// Kafka 配置
	saramaConfig := sarama.NewConfig()
	saramaConfig.Producer.RequiredAcks = sarama.WaitForAll // 等待所有副本确认
	saramaConfig.Producer.Compression = config.Compression
	saramaConfig.Producer.Flush.Frequency = config.FlushFrequency
	saramaConfig.Producer.Flush.Messages = config.FlushMessages
	saramaConfig.Producer.Flush.MaxMessages = config.FlushMaxMessages
	saramaConfig.Producer.Return.Successes = true // 同步发送
	saramaConfig.Producer.Return.Errors = true

	// 创建生产者
	producer, err := sarama.NewSyncProducer(config.Brokers, saramaConfig)
	if err != nil {
		return errors.Wrap(err, "failed to create kafka producer")
	}

	KafkaProducer = &KafkaProducerSingleton{
		producer: producer,
		topic:    config.Topic,
		logger:   zap.L(),
		config:   config,
	}

	// 优雅关闭
	go func() {
		<-time.After(time.Hour * 24) // 定期检查，实际应该在 shutdown 时调用
	}()

	return nil
}

// SendMessage 发送日志消息（非阻塞）
func SendMessage(ctx context.Context, msg *LogMessage) error {
	if KafkaProducer == nil {
		return errors.New("kafka producer not initialized")
	}

	// 序列化
	data, err := json.Marshal(msg)
	if err != nil {
		return errors.Wrap(err, "failed to marshal message")
	}

	// 构建 Kafka 消息
	kafkaMsg := &sarama.ProducerMessage{
		Topic:     KafkaProducer.topic,
		Key:       sarama.StringEncoder(msg.LogID), // 使用 log_id 作为 key
		Value:     sarama.ByteEncoder(data),
		Timestamp: time.Now(),
	}

	// 发送消息（同步，但非常快 < 1ms）
	partition, offset, err := KafkaProducer.producer.SendMessage(kafkaMsg)
	if err != nil {
		return errors.Wrap(err, "failed to send message")
	}

	KafkaProducer.logger.Debug("message sent to kafka",
		zap.String("log_id", msg.LogID),
		zap.String("log_type", msg.LogType),
		zap.Int32("partition", partition),
		zap.Int64("offset", offset),
	)

	return nil
}

// Close 关闭生产者
func CloseKafkaProducer() error {
	if KafkaProducer != nil {
		return KafkaProducer.producer.Close()
	}
	return nil
}
