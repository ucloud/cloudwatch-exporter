package client

import (
	"context"
	"fmt"
	"time"

	sdkhttp "github.com/ucloud/ucloud-sdk-go/private/protocol/http"
	"github.com/ucloud/ucloud-sdk-go/ucloud"
	"github.com/ucloud/ucloud-sdk-go/ucloud/auth"
	sdklog "github.com/ucloud/ucloud-sdk-go/ucloud/log"
	"github.com/ucloud/ucloud-sdk-go/ucloud/request"
	"go.uber.org/zap"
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

// NewClient 构建客户端
func NewClient(endpoint, publicKey, privateKey string, timeoutMs int, log *zap.SugaredLogger) (*Client, error) {
	cfg := ucloud.NewConfig()
	cfg.BaseUrl = endpoint
	cfg.Timeout = time.Duration(timeoutMs) * time.Millisecond
	cfg.LogLevel = sdklog.WarnLevel

	cred := auth.NewCredential()
	cred.PublicKey = publicKey
	cred.PrivateKey = privateKey

	client := ucloud.NewClient(&cfg, &cred)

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
		c.log.Errorf("[ERROR] QueryInstant request failed: ProductKey=%s, ProjectId=%s, Region=%s, MetricInfos=%+v, err=%v",
			req.ProductKey, req.ProjectId, req.Region, req.MetricInfos, err)
		return nil, fmt.Errorf("invoke action: %w", err)
	}

	if respBody.RetCode != 0 {
		c.log.Errorf("[ERROR] QueryInstant response error: ProductKey=%s, ProjectId=%s, Region=%s, RetCode=%d, Message=%s",
			req.ProductKey, req.ProjectId, req.Region, respBody.RetCode, respBody.Message)
		return nil, fmt.Errorf("upstream error: RetCode=%d, Message=%s", respBody.RetCode, respBody.Message)
	}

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
