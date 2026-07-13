package client

import (
	"context"
	"fmt"
	"time"

	"github.com/ucloud/ucloud-sdk-go/ucloud"
	"github.com/ucloud/ucloud-sdk-go/ucloud/auth"
	"github.com/ucloud/ucloud-sdk-go/ucloud/log"
)

// Client 封装 UCloud SDK 的通用网关调用
type Client struct {
	client   *ucloud.Client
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

	return &Client{
		client:   client,
		endpoint: endpoint,
		timeout:  time.Duration(timeoutMs) * time.Millisecond,
	}, nil
}

// QueryInstant 查询瞬时值，自动分批
func (c *Client) QueryInstant(ctx context.Context, productKey, projectId, region string, metricInfos []MetricReqInfo) (*QueryInstantResponse, error) {
	// 分批
	batches := c.splitBatches(metricInfos)
	if len(batches) == 1 {
		return c.queryInstantBatch(ctx, productKey, projectId, region, batches[0])
	}

	// 多批并发调用并合并结果
	type result struct {
		resp *QueryInstantResponse
		err  error
	}
	results := make(chan result, len(batches))

	for _, batch := range batches {
		batch := batch
		go func() {
			resp, err := c.queryInstantBatch(ctx, productKey, projectId, region, batch)
			results <- result{resp, err}
		}()
	}

	// 合并
	merged := &QueryInstantResponse{}
	for i := 0; i < len(batches); i++ {
		res := <-results
		if res.err != nil {
			return nil, fmt.Errorf("batch %d failed: %w", i, res.err)
		}
		merged.Data.List = append(merged.Data.List, res.resp.Data.List...)
		merged.Data.InvalidResourceIds = append(merged.Data.InvalidResourceIds, res.resp.Data.InvalidResourceIds...)
	}

	return merged, nil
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
		log.Errorf("[ERROR] QueryInstant response error: ProductKey=%s, ProjectId=%s, Region=%s, RetCode=%d, Message=%s, InvalidResourceIds=%v",
			req.ProductKey, req.ProjectId, req.Region, respBody.RetCode, respBody.Message, respBody.Data.InvalidResourceIds)
		return nil, fmt.Errorf("upstream error: RetCode=%d, Message=%s", respBody.RetCode, respBody.Message)
	}

	return respBody, nil
}

// splitBatches 按 CloudWatch API 限制（单批最多 10 个 series）切分
func (c *Client) splitBatches(items []MetricReqInfo) [][]MetricReqInfo {
	const batchMax = 10 // CloudWatch API 限制单次最多 10 个 series

	if len(items) <= batchMax {
		return [][]MetricReqInfo{items}
	}

	var batches [][]MetricReqInfo
	for i := 0; i < len(items); i += batchMax {
		end := i + batchMax
		if end > len(items) {
			end = len(items)
		}
		batches = append(batches, items[i:end])
	}
	return batches
}

// GetProductMetrics 获取产品支持的所有指标列表
func (c *Client) GetProductMetrics(ctx context.Context, productKey, projectId string) ([]string, error) {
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

	// 从 List 中提取指标名称（Metric 字段），过滤已删除的指标，并去重
	metricsMap := make(map[string]struct{})
	for _, item := range respBody.Data.List {
		if item.Metric != "" && item.DeletedAt == 0 {
			metricsMap[item.Metric] = struct{}{}
		}
	}

	metrics := make([]string, 0, len(metricsMap))
	for metric := range metricsMap {
		metrics = append(metrics, metric)
	}

	return metrics, nil
}
