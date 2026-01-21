package relay

import (
	"bytes"
	"time"

	"github.com/QuantumNous/new-api/logger"
	relaycommon "github.com/QuantumNous/new-api/relay/common"

	"github.com/gin-gonic/gin"
)

const (
	// MaxStreamLogBufferSize 流式响应最大缓存大小（10MB）
	// 超过此大小将截断响应，避免内存溢出
	MaxStreamLogBufferSize = 10 * 1024 * 1024
)

// LogRequest 记录请求日志到 Kafka
func LogRequest(c *gin.Context, relayInfo *relaycommon.RelayInfo, requestBody []byte) string {
	if logger.KafkaProducer == nil {
		return "" // Kafka 未配置
	}

	return logger.WriteRequestLogKafka(
		c,
		relayInfo.UserId,
		relayInfo.TokenId,
		relayInfo.OriginModelName,
		relayInfo.IsStream,
		requestBody,
	)
}

// LogError 记录错误日志到 Kafka
func LogError(c *gin.Context, errCode string, errMsg string) {
	if logger.KafkaProducer == nil {
		return
	}

	logger.WriteErrorLogKafka(c, errCode, errMsg)
}

// LogStreamResponse 记录流式响应（完整内容）
func LogStreamResponse(c *gin.Context, relayInfo *relaycommon.RelayInfo, durationMs int, responseBody []byte, chunkCount int) {
	if logger.KafkaProducer == nil {
		return
	}

	// 检查响应体大小
	if len(responseBody) > MaxStreamLogBufferSize {
		// 超过上限，截断并添加标记
		truncated := responseBody[:MaxStreamLogBufferSize]
		truncated = append(truncated, []byte("\n\n... (response too large, truncated)")...)
		responseBody = truncated
	}

	logger.WriteResponseLogKafka(c, responseBody, durationMs)
}

// LogNonStreamResponse 记录非流式响应元数据
// 用于非流式请求（Audio, Image, Embedding 等），此时响应体已写入客户端无法捕获
func LogNonStreamResponse(c *gin.Context, relayInfo *relaycommon.RelayInfo) {
	if logger.KafkaProducer == nil {
		return
	}

	durationMs := int(time.Now().Sub(relayInfo.StartTime).Milliseconds())
	// 响应体记录为空对象，因为无法捕获已写入的响应
	logger.WriteResponseLogKafka(c, []byte("{}"), durationMs)
}

// ResponseWriterWrapper 响应写入包装器，用于捕获流式响应
type ResponseWriterWrapper struct {
	gin.ResponseWriter
	buffer        *bytes.Buffer
	maxBufferSize int
	chunkCount    int
	firstByteTime int64 // Unix timestamp (milliseconds)
	lastByteTime  int64 // Unix timestamp (milliseconds)
	truncated      bool
}

// NewResponseWriterWrapper 创建响应写入包装器
func NewResponseWriterWrapper(writer gin.ResponseWriter) *ResponseWriterWrapper {
	return &ResponseWriterWrapper{
		ResponseWriter: writer,
		buffer:         &bytes.Buffer{},
		maxBufferSize:  MaxStreamLogBufferSize,
		firstByteTime:  0,
		lastByteTime:   0,
		truncated:      false,
		chunkCount:     0,
	}
}

// Write 拦截写入操作，同时缓存数据
func (w *ResponseWriterWrapper) Write(data []byte) (int, error) {
	// 记录首次写入时间
	if w.firstByteTime == 0 {
		w.firstByteTime = currentTimeMillis()
	}

	// 更新最后写入时间
	w.lastByteTime = currentTimeMillis()

	// chunk 计数
	w.chunkCount++

	// 写入到客户端（不阻塞）
	n, err := w.ResponseWriter.Write(data)

	// 同时缓存到内存（用于日志记录）
	if !w.truncated && err == nil {
		// 检查是否超过上限
		if w.buffer.Len()+len(data) > w.maxBufferSize {
			// 写入剩余空间
			remaining := w.maxBufferSize - w.buffer.Len()
			if remaining > 0 {
				w.buffer.Write(data[:remaining])
			}
			// 标记为已截断
			w.truncated = true
		} else {
			// 未超过上限，全部缓存
			w.buffer.Write(data)
		}
	}

	return n, err
}

// WriteString 拦截字符串写入
func (w *ResponseWriterWrapper) WriteString(s string) (int, error) {
	return w.Write([]byte(s))
}

// GetBuffer 获取缓存的响应体
func (w *ResponseWriterWrapper) GetBuffer() *bytes.Buffer {
	return w.buffer
}

// GetBody 获取缓存的响应体（bytes）
func (w *ResponseWriterWrapper) GetBody() []byte {
	body := w.buffer.Bytes()

	// 如果被截断，添加截断标记
	if w.truncated {
		body = append(body, []byte("\n\n... (response truncated due to size limit)")...)
	}

	return body
}

// IsTruncated 是否被截断
func (w *ResponseWriterWrapper) IsTruncated() bool {
	return w.truncated
}

// GetChunkCount 获取 chunk 数量
func (w *ResponseWriterWrapper) GetChunkCount() int {
	return w.chunkCount
}

// GetFirstByteTime 获取首次写入时间（毫秒）
func (w *ResponseWriterWrapper) GetFirstByteTime() int64 {
	return w.firstByteTime
}

// GetLastByteTime 获取最后写入时间（毫秒）
func (w *ResponseWriterWrapper) GetLastByteTime() int64 {
	return w.lastByteTime
}

// currentTimeMillis 获取当前时间戳（毫秒）
func currentTimeMillis() int64 {
	return int64(float64(time.Now().UnixNano()) / 1000000)
}

// StreamMetrics 流式响应指标
type StreamMetrics struct {
	ChunkCount     int
	FirstByteTime  int64
	LastByteTime   int64
	DurationMs     int
	TotalBytes     int
	Truncated      bool
}

// GetStreamMetrics 获取流式响应指标
func (w *ResponseWriterWrapper) GetStreamMetrics() StreamMetrics {
	var durationMs int
	if w.firstByteTime > 0 && w.lastByteTime > 0 {
		durationMs = int(w.lastByteTime - w.firstByteTime)
	}

	return StreamMetrics{
		ChunkCount:    w.chunkCount,
		FirstByteTime: w.firstByteTime,
		LastByteTime:  w.lastByteTime,
		DurationMs:    durationMs,
		TotalBytes:    w.buffer.Len(),
		Truncated:     w.truncated,
	}
}
