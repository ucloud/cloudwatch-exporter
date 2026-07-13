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
	batchMax int
}

// NewClient 构建客户端
func NewClient(endpoint, publicKey, privateKey string, timeoutMs, batchMax int) (*Client, error) {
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
		batchMax: batchMax,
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

	// 调用前记录请求
	log.Printf("[DEBUG] QueryInstant request: ProductKey=%s, ProjectId=%s, Region=%s, MetricInfos=%+v",
		req.ProductKey, req.ProjectId, req.Region, req.MetricInfos)

	// 用 SDK 的 InvokeAction 通用调用（自动签名）
	respBody := &QueryInstantResponse{}
	err := c.client.InvokeAction("QueryMetricDataSetInstant", req, respBody)
	if err != nil {
		return nil, fmt.Errorf("invoke action: %w", err)
	}

	// 调用后记录完整响应
	log.Printf("[DEBUG] QueryInstant response: RetCode=%d, Message=%s, List length=%d, InvalidResourceIds=%v",
		respBody.RetCode, respBody.Message, len(respBody.Data.List), respBody.Data.InvalidResourceIds)

	if respBody.RetCode != 0 {
		return nil, fmt.Errorf("upstream error: RetCode=%d, Message=%s", respBody.RetCode, respBody.Message)
	}

	return respBody, nil
}

// splitBatches 按 batchMax 切分
func (c *Client) splitBatches(items []MetricReqInfo) [][]MetricReqInfo {
	if len(items) <= c.batchMax {
		return [][]MetricReqInfo{items}
	}

	var batches [][]MetricReqInfo
	for i := 0; i < len(items); i += c.batchMax {
		end := i + c.batchMax
		if end > len(items) {
			end = len(items)
		}
		batches = append(batches, items[i:end])
	}
	return batches
}
