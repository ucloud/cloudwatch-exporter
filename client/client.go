package client

import (
	"context"
	"fmt"
	"io"
	"time"

	"github.com/prometheus/client_golang/prometheus"
	sdkhttp "github.com/ucloud/ucloud-sdk-go/private/protocol/http"
	"github.com/ucloud/ucloud-sdk-go/ucloud"
	"github.com/ucloud/ucloud-sdk-go/ucloud/auth"
	sdklog "github.com/ucloud/ucloud-sdk-go/ucloud/log"
	"github.com/ucloud/ucloud-sdk-go/ucloud/request"
	"go.uber.org/zap"
	"go.uber.org/zap/zapcore"
)

// queryInstantBatchTotal 统计 QueryInstant API 调用次数（按结果分：success / error）
var queryInstantBatchTotal = prometheus.NewCounterVec(
	prometheus.CounterOpts{
		Name: "cloudwatch_query_instant_batch_total",
		Help: "Total number of QueryInstant (queryInstantBatch) API calls.",
	},
	[]string{"result"}, // "success" or "error"
)

// Client 封装 UCloud SDK 的通用网关调用
type Client struct {
	client   *ucloud.Client
	cfg      *ucloud.Config
	cred     *auth.Credential
	endpoint string
	timeout  time.Duration
	log      *zap.SugaredLogger
}

func init() {
	prometheus.MustRegister(queryInstantBatchTotal)
}

// NewClient 构建客户端
func NewClient(endpoint, publicKey, privateKey string, timeoutMs int, log *zap.SugaredLogger) (*Client, error) {
	cfg := ucloud.NewConfig()
	cfg.BaseUrl = endpoint
	cfg.Timeout = time.Duration(timeoutMs) * time.Millisecond
	cfg.MaxRetries = 3
	// SDK 内部通过此级别决定是否调用 Debugf 打印请求/响应体
	// 设为 DebugLevel 让 SDK 始终产出日志，由 zap 的 log.level 配置最终过滤
	cfg.LogLevel = sdklog.DebugLevel

	cred := auth.NewCredential()
	cred.PublicKey = publicKey
	cred.PrivateKey = privateKey

	client := ucloud.NewClient(&cfg, &cred)

	// 注入 zap 日志适配器，SDK 日志统一走项目 zap logger
	client.SetLogger(&zapSdkLogger{sugar: log})

		// 添加 x-api-lang 请求头
	client.AddHttpRequestHandler(func(c *ucloud.Client, req *sdkhttp.HttpRequest) (*sdkhttp.HttpRequest, error) {
		_ = req.SetHeader("X-Api-Lang", "zh_CN")
		return req, nil
	})

	return &Client{
		client:   client,
		cfg:      &cfg,
		cred:     &cred,
		endpoint: endpoint,
		timeout:  time.Duration(timeoutMs) * time.Millisecond,
		log:      log,
	}, nil
}

// QueryInstant 查询瞬时值（单批，poller 层已做分批）
func (c *Client) QueryInstant(ctx context.Context, productKey, projectId, region string, metricInfos []MetricReqInfo) (*QueryInstantResponse, error) {
	return c.queryInstantBatch(productKey, projectId, region, metricInfos)
}

// queryInstantBatch 单批请求
func (c *Client) queryInstantBatch(productKey, projectId, region string, metricInfos []MetricReqInfo) (*QueryInstantResponse, error) {
	req := &QueryInstantRequest{
		ProductKey:  productKey,
		MetricInfos: metricInfos,
		ProjectId:   projectId,
		Region:      region,
	}
	req.SetAction("QueryLatestMetricData")
	// 使用 JSON 编码，保证 TagList 等嵌套结构正确序列化
	req.SetEncoder(request.NewJSONEncoder(c.cfg, c.cred))

	// 用 SDK 的 InvokeAction 通用调用（自动签名）
	respBody := &QueryInstantResponse{}
	err := c.client.InvokeAction("QueryLatestMetricData", req, respBody)
	if err != nil {
		queryInstantBatchTotal.WithLabelValues("error").Inc()
		c.log.Errorf("[ERROR] QueryInstant request failed: ProductKey=%s, ProjectId=%s, Region=%s, MetricInfos=%+v, err=%v",
			req.ProductKey, req.ProjectId, req.Region, req.MetricInfos, err)
		return nil, fmt.Errorf("invoke action: %w", err)
	}

	if respBody.RetCode != 0 {
		queryInstantBatchTotal.WithLabelValues("error").Inc()
		c.log.Errorf("[ERROR] QueryInstant response error: ProductKey=%s, ProjectId=%s, Region=%s, RetCode=%d, Message=%s",
			req.ProductKey, req.ProjectId, req.Region, respBody.RetCode, respBody.Message)
		return nil, fmt.Errorf("upstream error: RetCode=%d, Message=%s", respBody.RetCode, respBody.Message)
	}
	queryInstantBatchTotal.WithLabelValues("success").Inc()
	return respBody, nil
}

// GetProductMetrics 获取产品支持的普通指标列表（含上报频率）
func (c *Client) GetProductMetrics(ctx context.Context, productKey, projectId string) ([]MetricDef, error) {
	req := &GetProductMetricsRequest{
		ProductKey: productKey,
		ProjectId:  projectId,
	}
	req.SetAction("GetProductMetrics")
	req.SetEncoder(request.NewJSONEncoder(c.cfg, c.cred))

	respBody := &GetProductMetricsResponse{}
	err := c.client.InvokeAction("GetProductMetrics", req, respBody)
	if err != nil {
		c.log.Errorf("[ERROR] GetProductMetrics request failed: ProductKey=%s, ProjectId=%s, err=%v",
			req.ProductKey, req.ProjectId, err)
		return nil, fmt.Errorf("invoke action: %w", err)
	}

	if respBody.RetCode != 0 {
		c.log.Errorf("[ERROR] GetProductMetrics response error: ProductKey=%s, ProjectId=%s, RetCode=%d, Message=%s",
			req.ProductKey, req.ProjectId, respBody.RetCode, respBody.Message)
		return nil, fmt.Errorf("upstream error: RetCode=%d, Message=%s", respBody.RetCode, respBody.Message)
	}

	return extractMetricDefs(respBody.Data.List), nil
}

// GetProductHighPrecisionMetrics 获取产品高精度指标列表
func (c *Client) GetProductHighPrecisionMetrics(ctx context.Context, productKey, projectId string) ([]MetricDef, error) {
	req := &GetProductHighPrecisionMetricsRequest{
		ProductKey: productKey,
		ProjectId:  projectId,
	}
	req.SetAction("GetProductHighPrecisionMetrics")
	req.SetEncoder(request.NewJSONEncoder(c.cfg, c.cred))

	respBody := &GetProductHighPrecisionMetricsResponse{}
	err := c.client.InvokeAction("GetProductHighPrecisionMetrics", req, respBody)
	if err != nil {
		c.log.Errorf("[ERROR] GetProductHighPrecisionMetrics request failed: ProductKey=%s, ProjectId=%s, err=%v",
			req.ProductKey, req.ProjectId, err)
		return nil, fmt.Errorf("invoke action: %w", err)
	}

	if respBody.RetCode != 0 {
		c.log.Errorf("[ERROR] GetProductHighPrecisionMetrics response error: ProductKey=%s, ProjectId=%s, RetCode=%d, Message=%s",
			req.ProductKey, req.ProjectId, respBody.RetCode, respBody.Message)
		return nil, fmt.Errorf("upstream error: RetCode=%d, Message=%s", respBody.RetCode, respBody.Message)
	}
	return extractMetricDefs(respBody.Data.List), nil
}

// ListResource 获取产品下资源列表（单页）
func (c *Client) ListResource(ctx context.Context, productKey, projectId, region string, limit, offset int) (*ListResourceResponse, error) {
	req := &ListResourceRequest{
		ProductKey: productKey,
		ProjectId:  projectId,
		Region:     region,
		Limit:      limit,
		Offset:     offset,
	}
	req.SetAction("ListResource")
	req.SetEncoder(request.NewJSONEncoder(c.cfg, c.cred))

	respBody := &ListResourceResponse{}
	err := c.client.InvokeAction("ListResource", req, respBody)
	if err != nil {
		c.log.Errorf("[ERROR] ListResource request failed: ProductKey=%s, ProjectId=%s, Region=%s, Limit=%d, Offset=%d, err=%v",
			req.ProductKey, req.ProjectId, req.Region, req.Limit, req.Offset, err)
		return nil, fmt.Errorf("invoke action: %w", err)
	}

	if respBody.RetCode != 0 {
		c.log.Errorf("[ERROR] ListResource response error: ProductKey=%s, ProjectId=%s, Region=%s, RetCode=%d, Message=%s",
			req.ProductKey, req.ProjectId, req.Region, respBody.RetCode, respBody.Message)
		return nil, fmt.Errorf("upstream error: RetCode=%d, Message=%s", respBody.RetCode, respBody.Message)
	}
	return respBody, nil
}

// ListAllResources 分页获取产品下所有资源 ID
func (c *Client) ListAllResources(ctx context.Context, productKey, projectId, region string) ([]string, error) {
	const pageSize = 200
	var allResourceIds []string
	offset := 0

	for {
		resp, err := c.ListResource(ctx, productKey, projectId, region, pageSize, offset)
		if err != nil {
			return nil, err
		}

		for _, item := range resp.Data.List {
			if item.ResourceId != "" {
				allResourceIds = append(allResourceIds, item.ResourceId)
			}
		}

		offset += pageSize
		if offset >= resp.Data.Total {
			break
		}
	}

	return allResourceIds, nil
}

// extractMetricDefs 从 MetricListItem 列表中提取指标定义，过滤已删除的指标并去重
func extractMetricDefs(items []MetricListItem) []MetricDef {
	seen := make(map[string]struct{})
	metrics := make([]MetricDef, 0, len(items))
	for _, item := range items {
		if item.Metric != "" && item.DeletedAt == 0 {
			if _, exists := seen[item.Metric]; exists {
				continue
			}
			seen[item.Metric] = struct{}{}
			metrics = append(metrics, MetricDef{
				Metric:      item.Metric,
				FrequencyMs: item.FrequencyMs,
			})
		}
	}
	return metrics
}

// zapSdkLogger 将 zap SugaredLogger 适配为 SDK 的 log.Logger 接口
// SDK 的 logDebugHTTPHandler 会通过此适配器输出请求/响应详情
type zapSdkLogger struct {
	sugar *zap.SugaredLogger
}

func (z *zapSdkLogger) log(level zapcore.Level, msg string) {
	if ce := z.sugar.Desugar().Check(level, msg); ce != nil {
		ce.Write()
	}
}

func (z *zapSdkLogger) logf(level zapcore.Level, format string, args ...interface{}) {
	if ce := z.sugar.Desugar().Check(level, fmt.Sprintf(format, args...)); ce != nil {
		ce.Write()
	}
}

func (z *zapSdkLogger) Debug(args ...interface{})                   { z.log(zapcore.DebugLevel, fmt.Sprint(args...)) }
func (z *zapSdkLogger) Print(args ...interface{})                   { z.log(zapcore.DebugLevel, fmt.Sprint(args...)) }
func (z *zapSdkLogger) Info(args ...interface{})                    { z.log(zapcore.DebugLevel, fmt.Sprint(args...)) }
func (z *zapSdkLogger) Warn(args ...interface{})                    { z.log(zapcore.WarnLevel, fmt.Sprint(args...)) }
func (z *zapSdkLogger) Warning(args ...interface{})                 { z.log(zapcore.WarnLevel, fmt.Sprint(args...)) }
func (z *zapSdkLogger) Error(args ...interface{})                   { z.log(zapcore.ErrorLevel, fmt.Sprint(args...)) }
func (z *zapSdkLogger) Panic(args ...interface{})                   { z.log(zapcore.PanicLevel, fmt.Sprint(args...)); panic(fmt.Sprint(args...)) }
func (z *zapSdkLogger) Fatal(args ...interface{})                   { z.log(zapcore.FatalLevel, fmt.Sprint(args...)) }
func (z *zapSdkLogger) Debugf(f string, args ...interface{})        { z.logf(zapcore.DebugLevel, f, args...) }
func (z *zapSdkLogger) Printf(f string, args ...interface{})        { z.logf(zapcore.DebugLevel, f, args...) }
func (z *zapSdkLogger) Infof(f string, args ...interface{})         { z.logf(zapcore.DebugLevel, f, args...) }
func (z *zapSdkLogger) Warnf(f string, args ...interface{})         { z.logf(zapcore.WarnLevel, f, args...) }
func (z *zapSdkLogger) Warningf(f string, args ...interface{})      { z.logf(zapcore.WarnLevel, f, args...) }
func (z *zapSdkLogger) Errorf(f string, args ...interface{})        { z.logf(zapcore.ErrorLevel, f, args...) }
func (z *zapSdkLogger) Panicf(f string, args ...interface{})         { z.logf(zapcore.PanicLevel, f, args...); panic(fmt.Sprintf(f, args...)) }
func (z *zapSdkLogger) Fatalf(f string, args ...interface{})         { z.logf(zapcore.FatalLevel, f, args...) }
func (z *zapSdkLogger) SetOutput(w io.Writer)                        { /* zap 统一管理输出 */ }
func (z *zapSdkLogger) SetFormatter(_ sdklog.Formatter)              { /* zap 统一管理格式 */ }
func (z *zapSdkLogger) SetLevel(_ sdklog.Level)                      { /* 级别由 zap 配置决定 */ }
func (z *zapSdkLogger) GetLevel() sdklog.Level                       { return sdklog.DebugLevel }
