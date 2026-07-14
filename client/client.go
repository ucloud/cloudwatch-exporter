package client

import (
	"context"
	"fmt"
	"time"

	sdkhttp "github.com/ucloud/ucloud-sdk-go/private/protocol/http"
	"github.com/ucloud/ucloud-sdk-go/ucloud"
	"github.com/ucloud/ucloud-sdk-go/ucloud/auth"
	"github.com/ucloud/ucloud-sdk-go/ucloud/log"
	"github.com/ucloud/ucloud-sdk-go/ucloud/request"
)

// Client 封装 UCloud SDK 的通用网关调用
type Client struct {
	client   *ucloud.Client
	cfg      *ucloud.Config
	cred     *auth.Credential
	endpoint string
	timeout  time.Duration
}

// NewClient 构建客户端
func NewClient(endpoint, publicKey, privateKey string, timeoutMs int) (*Client, error) {
	cfg := ucloud.NewConfig()
	cfg.BaseUrl = endpoint
	cfg.LogLevel = log.WarnLevel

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
	}, nil
}

// QueryInstant 查询瞬时值（单批，poller 层已做分批）
func (c *Client) QueryInstant(ctx context.Context, productKey, projectId, region string, metricInfos []MetricReqInfo) (*QueryInstantResponse, error) {
	return c.queryInstantBatch(ctx, productKey, projectId, region, metricInfos)
}

// queryInstantBatch 单批请求
func (c *Client) queryInstantBatch(ctx context.Context, productKey, projectId, region string, metricInfos []MetricReqInfo) (*QueryInstantResponse, error) {
	req := &QueryInstantRequest{
		ProductKey:  productKey,
		MetricInfos: metricInfos,
		ProjectId:   projectId,
		Region:      region,
	}
	req.SetAction("QueryMetricDataSetInstant")
	// 使用 JSON 编码，保证 TagList 等嵌套结构正确序列化
	req.SetEncoder(request.NewJSONEncoder(c.cfg, c.cred))

	ctx, cancel := context.WithTimeout(ctx, c.timeout)
	defer cancel()

	// 用 SDK 的 InvokeAction 通用调用（自动签名）
	respBody := &QueryInstantResponse{}
	err := c.client.InvokeAction("QueryMetricDataSetInstant", req, respBody)
	if err != nil {
		log.Errorf("[ERROR] QueryInstant request failed: ProductKey=%s, ProjectId=%s, Region=%s, MetricInfos=%+v, err=%v",
			req.ProductKey, req.ProjectId, req.Region, req.MetricInfos, err)
		return nil, fmt.Errorf("invoke action: %w", err)
	}

	if respBody.RetCode != 0 {
		log.Errorf("[ERROR] QueryInstant response error: ProductKey=%s, ProjectId=%s, Region=%s, RetCode=%d, Message=%s",
			req.ProductKey, req.ProjectId, req.Region, respBody.RetCode, respBody.Message)
		return nil, fmt.Errorf("upstream error: RetCode=%d, Message=%s", respBody.RetCode, respBody.Message)
	}

	return respBody, nil
}

// GetProductMetrics 获取产品支持的所有指标列表（含上报频率）
func (c *Client) GetProductMetrics(ctx context.Context, productKey, projectId string) ([]MetricDef, error) {
	req := &GetProductMetricsRequest{
		ProductKey: productKey,
		ProjectId:  projectId,
	}
	req.SetAction("GetProductMetrics")

	ctx, cancel := context.WithTimeout(ctx, c.timeout)
	defer cancel()

	respBody := &GetProductMetricsResponse{}
	err := c.client.InvokeAction("GetProductMetrics", req, respBody)
	if err != nil {
		log.Errorf("[ERROR] GetProductMetrics request failed: ProductKey=%s, ProjectId=%s, err=%v",
			req.ProductKey, req.ProjectId, err)
		return nil, fmt.Errorf("invoke action: %w", err)
	}

	if respBody.RetCode != 0 {
		log.Errorf("[ERROR] GetProductMetrics response error: ProductKey=%s, ProjectId=%s, RetCode=%d, Message=%s",
			req.ProductKey, req.ProjectId, respBody.RetCode, respBody.Message)
		return nil, fmt.Errorf("upstream error: RetCode=%d, Message=%s", respBody.RetCode, respBody.Message)
	}

	// 从 List 中提取指标名称和上报频率，过滤已删除的指标，去重（同名取首次出现的频率）
	seen := make(map[string]struct{})
	metrics := make([]MetricDef, 0, len(respBody.Data.List))
	for _, item := range respBody.Data.List {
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

	return metrics, nil
}
