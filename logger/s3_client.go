// package: logger/s3_client.go
package logger

import (
	"bytes"
	"context"
	"fmt"
	"io"
	"path/filepath"
	"strings"
	"time"

	"github.com/aws/aws-sdk-go-v2/aws"
	"github.com/aws/aws-sdk-go-v2/config"
	"github.com/aws/aws-sdk-go-v2/credentials"
	"github.com/aws/aws-sdk-go-v2/service/s3"
	"github.com/pkg/errors"
	"go.uber.org/zap"
)

// S3Client S3/MinIO 客户端
var S3Client *S3ClientSingleton

// S3ClientSingleton S3 客户端单例
type S3ClientSingleton struct {
	client *s3.Client
	bucket string
	logger *zap.Logger
	config *S3Config
}

// S3Config S3 配置
type S3Config struct {
	Endpoint        string
	AccessKey       string
	SecretKey       string
	Bucket          string
	Region          string
	UseSSL          bool
	ThresholdBytes  int64  // 大小阈值（字节），超过此值上传到S3
	PathPrefix      string // S3 路径前缀，例如: "request-logs"
}

// InitS3Client 初始化 S3 客户端
func InitS3Client(cfg *S3Config) error {
	if S3Client != nil {
		return nil // 已初始化
	}

	// 默认配置
	if cfg == nil {
		cfg = &S3Config{
			Endpoint:       "",  // 空，使用AWS S3
			AccessKey:      "",
			SecretKey:      "",
			Bucket:         "",
			Region:         "us-east-1",
			UseSSL:         true,
			ThresholdBytes: 1024, // 默认 1KB
			PathPrefix:     "request-logs",
		}
	}

	// 如果未配置密钥，跳过初始化
	if cfg.AccessKey == "" || cfg.SecretKey == "" || cfg.Bucket == "" {
		zap.L().Info("S3 not configured, skipping initialization")
		return nil
	}

	// 创建 AWS 配置
	awsCfg, err := config.LoadDefaultConfig(context.TODO(),
		config.WithRegion(cfg.Region),
		config.WithCredentialsProvider(credentials.NewStaticCredentialsProvider(
			cfg.AccessKey,
			cfg.SecretKey,
			"",
		)),
	)
	if err != nil {
		return errors.Wrap(err, "failed to load aws config")
	}

	// 创建 S3 客户端
	client := s3.NewFromConfig(awsCfg, func(o *s3.Options) {
		if cfg.Endpoint != "" {
			// 自定义端点（MinIO或其他S3兼容服务）
			o.BaseEndpoint = aws.String(getEndpointURL(cfg.Endpoint, cfg.UseSSL))
		}
	})

	S3Client = &S3ClientSingleton{
		client: client,
		bucket: cfg.Bucket,
		logger: zap.L(),
		config: cfg,
	}

	zap.L().Info("S3 client initialized",
		zap.String("bucket", cfg.Bucket),
		zap.String("endpoint", cfg.Endpoint),
		zap.Int64("threshold_bytes", cfg.ThresholdBytes),
	)

	return nil
}

// getEndpointURL 构建完整的端点URL
func getEndpointURL(endpoint string, useSSL bool) string {
	endpoint = strings.TrimPrefix(endpoint, "http://")
	endpoint = strings.TrimPrefix(endpoint, "https://")

	if useSSL {
		return "https://" + endpoint
	}
	return "http://" + endpoint
}

// ShouldUseS3 判断是否应该使用S3存储（根据大小阈值）
func (c *S3ClientSingleton) ShouldUseS3(dataSize int) bool {
	if c == nil || c.config == nil {
		return false
	}
	return int64(dataSize) >= c.config.ThresholdBytes
}

// UploadRequestBody 上传请求体到S3
func (c *S3ClientSingleton) UploadRequestBody(ctx context.Context, logID string, requestBody []byte) (string, int64, error) {
	return c.uploadData(ctx, logID, "request", requestBody)
}

// UploadResponseBody 上传响应体到S3
func (c *S3ClientSingleton) UploadResponseBody(ctx context.Context, logID string, responseBody []byte) (string, int64, error) {
	return c.uploadData(ctx, logID, "response", responseBody)
}

// uploadData 上传数据到S3
func (c *S3ClientSingleton) uploadData(ctx context.Context, logID string, dataType string, data []byte) (string, int64, error) {
	if c == nil {
		return "", 0, errors.New("S3 client not initialized")
	}

	// 生成S3路径：{prefix}/{year}/{month}/{day}/{log_id}_{type}.json
	date := time.Now()
	s3Key := filepath.Join(
		c.config.PathPrefix,
		date.Format("2006"),
		date.Format("01"),
		date.Format("02"),
		fmt.Sprintf("%s_%s.json", logID, dataType),
	)

	// 上传到S3
	putObjectInput := &s3.PutObjectInput{
		Bucket:      aws.String(c.bucket),
		Key:         aws.String(s3Key),
		Body:        bytes.NewReader(data),
		ContentType: aws.String("application/json"),
		Metadata: map[string]string{
			"log_id":     logID,
			"data_type":  dataType,
			"uploaded_at": time.Now().Format(time.RFC3339),
		},
	}

	// 使用Snappy压缩（如果数据很大）
	if len(data) > 100*1024 { // > 100KB
		// 可以添加压缩逻辑
		// compressed := compressData(data)
		// putObjectInput.Body = bytes.NewReader(compressed)
		// putObjectInput.ContentEncoding = aws.String("snappy")
	}

	_, err := c.client.PutObject(ctx, putObjectInput)
	if err != nil {
		return "", 0, errors.Wrap(err, "failed to upload to s3")
	}

	c.logger.Debug("uploaded to s3",
		zap.String("log_id", logID),
		zap.String("data_type", dataType),
		zap.String("s3_key", s3Key),
		zap.Int("size", len(data)),
	)

	return s3Key, int64(len(data)), nil
}

// DownloadData 从S3下载数据
func (c *S3ClientSingleton) DownloadData(ctx context.Context, s3Key string) ([]byte, error) {
	if c == nil {
		return nil, errors.New("S3 client not initialized")
	}

	getObjectInput := &s3.GetObjectInput{
		Bucket: aws.String(c.bucket),
		Key:    aws.String(s3Key),
	}

	result, err := c.client.GetObject(ctx, getObjectInput)
	if err != nil {
		return nil, errors.Wrap(err, "failed to download from s3")
	}
	defer result.Body.Close()

	data, err := io.ReadAll(result.Body)
	if err != nil {
		return nil, errors.Wrap(err, "failed to read s3 object body")
	}

	return data, nil
}

// DeleteData 从S3删除数据
func (c *S3ClientSingleton) DeleteData(ctx context.Context, s3Key string) error {
	if c == nil {
		return errors.New("S3 client not initialized")
	}

	deleteObjectInput := &s3.DeleteObjectInput{
		Bucket: aws.String(c.bucket),
		Key:    aws.String(s3Key),
	}

	_, err := c.client.DeleteObject(ctx, deleteObjectInput)
	if err != nil {
		return errors.Wrap(err, "failed to delete from s3")
	}

	c.logger.Debug("deleted from s3", zap.String("s3_key", s3Key))
	return nil
}

// GetPresignedURL 生成预签名URL（用于直接访问，无需通过API）
func (c *S3ClientSingleton) GetPresignedURL(ctx context.Context, s3Key string, expiration time.Duration) (string, error) {
	if c == nil {
		return "", errors.New("S3 client not initialized")
	}

	presignClient := s3.NewPresignClient(c.client)

	presignResult, err := presignClient.PresignGetObject(ctx, &s3.GetObjectInput{
		Bucket: aws.String(c.bucket),
		Key:    aws.String(s3Key),
	}, s3.WithPresignExpires(expiration))
	if err != nil {
		return "", errors.Wrap(err, "failed to generate presigned url")
	}

	return presignResult.URL, nil
}

// Close 关闭S3客户端连接
func (c *S3ClientSingleton) Close() error {
	// S3客户端不需要显式关闭
	return nil
}
