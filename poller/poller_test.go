package poller

import (
	"context"
	"errors"
	"testing"
	"time"

	"ucloud-exporter/client"
	"ucloud-exporter/config"
)

// mockClient 模拟客户端
type mockClient struct {
	queryInstantFunc       func(ctx context.Context, productKey string, metricInfos []client.MetricReqInfo) (*client.QueryInstantResponse, error)
	getProductMetricsFunc  func(ctx context.Context, productKey, projectId string) ([]string, error)
}

func (m *mockClient) QueryInstant(ctx context.Context, productKey, projectId, region string, metricInfos []client.MetricReqInfo) (*client.QueryInstantResponse, error) {
	if m.queryInstantFunc != nil {
		return m.queryInstantFunc(ctx, productKey, metricInfos)
	}
	return &client.QueryInstantResponse{}, nil
}

func (m *mockClient) GetProductMetrics(ctx context.Context, productKey, projectId string) ([]string, error) {
	if m.getProductMetricsFunc != nil {
		return m.getProductMetricsFunc(ctx, productKey, projectId)
	}
	return []string{}, nil
}

// testPollOnce 测试辅助函数：执行 pollOnce 并处理工作队列
func testPollOnce(t *testing.T, p *Poller, scrapeItem config.ScrapeItem) {
	t.Helper()

	workChan := make(chan workItem, 10)
	resultChan := make(chan workResult, 10)
	ctx := context.Background()

	// 启动一个 worker
	go func() {
		for work := range workChan {
			resp, err := p.client.QueryInstant(ctx, work.scrapeItem.ProductKey, work.projectId, work.region, work.metricInfos)
			resultChan <- workResult{
				scrapeItem: work.scrapeItem,
				projectId:  work.projectId,
				region:     work.region,
				response:   resp,
				err:        err,
			}
		}
		close(resultChan)
	}()

	// 启动结果收集器
	done := make(chan struct{})
	go func() {
		for result := range resultChan {
			if result.err != nil {
				continue
			}
			samples := p.convertToSamples(result.scrapeItem, result.projectId, result.region, result.response)
			p.store.PutBatch(samples)
		}
		close(done)
	}()

	// 调用 pollOnce
	p.pollOnce(ctx, scrapeItem, workChan)

	// 等待处理完成
	close(workChan)
	<-done
}

func TestPoller_PollOnce_Success(t *testing.T) {
	mockResp := &client.QueryInstantResponse{
		Data: client.QueryInstantData{
			List: []client.MetricInfo{
				{
					Metric: "cpu_usage",
					Results: []client.MetricValues{
						{
							ResourceId: "uhost-123",
							Values: []client.MetricPoint{
								{Timestamp: time.Now().Unix(), Value: 45.5},
							},
						},
					},
				},
			},
		},
	}

	mock := &mockClient{
		queryInstantFunc: func(ctx context.Context, productKey string, metricInfos []client.MetricReqInfo) (*client.QueryInstantResponse, error) {
			return mockResp, nil
		},
	}

	st := NewStore()
	scrapeItem := config.ScrapeItem{
		ProductKey:      "cvm",
		ResourceIds:     []string{"uhost-123"},
		Metrics:         []string{"cpu_usage"},
		PollIntervalSec: 60,
	}

	p := &Poller{
		client:          mock,
		store:           st,
		scrapeItems:     []config.ScrapeItem{scrapeItem},
		globalProjectId: "org-test",
		globalRegion:    "cn-bj2",
		staleMultiplier: 3,
		concurrency:     4,
	}

	testPollOnce(t, p, scrapeItem)

	// 验证数据已存入 store
	samples := st.GetAll()
	if len(samples) != 1 {
		t.Fatalf("expected 1 sample, got %d", len(samples))
	}
	if samples[0].Value != 45.5 {
		t.Errorf("expected value 45.5, got %f", samples[0].Value)
	}
	if samples[0].ProductKey != "cvm" {
		t.Errorf("expected productKey cvm, got %s", samples[0].ProductKey)
	}
}

func TestPoller_PollOnce_ClientError(t *testing.T) {
	mock := &mockClient{
		queryInstantFunc: func(ctx context.Context, productKey string, metricInfos []client.MetricReqInfo) (*client.QueryInstantResponse, error) {
			return nil, errors.New("network error")
		},
	}

	st := NewStore()
	scrapeItem := config.ScrapeItem{
		ProductKey:      "cvm",
		ResourceIds:     []string{"uhost-123"},
		Metrics:         []string{"cpu_usage"},
		PollIntervalSec: 60,
	}

	p := &Poller{
		client:          mock,
		store:           st,
		scrapeItems:     []config.ScrapeItem{scrapeItem},
		globalProjectId: "org-test",
		globalRegion:    "cn-bj2",
		staleMultiplier: 3,
		concurrency:     4,
	}

	// pollOnce 不返回 error，只记录日志，因此不会导致测试失败
	testPollOnce(t, p, scrapeItem)

	// 验证 store 仍为空
	samples := st.GetAll()
	if len(samples) != 0 {
		t.Errorf("expected 0 samples after error, got %d", len(samples))
	}
}

func TestPoller_PollOnce_MultipleMetrics(t *testing.T) {
	mockResp := &client.QueryInstantResponse{
		Data: client.QueryInstantData{
			List: []client.MetricInfo{
				{
					Metric: "cpu_usage",
					Results: []client.MetricValues{
						{
							ResourceId: "uhost-123",
							Values:     []client.MetricPoint{{Timestamp: time.Now().Unix(), Value: 45.5}},
						},
					},
				},
				{
					Metric: "mem_usage",
					Results: []client.MetricValues{
						{
							ResourceId: "uhost-123",
							Values:     []client.MetricPoint{{Timestamp: time.Now().Unix(), Value: 60.2}},
						},
					},
				},
			},
		},
	}

	mock := &mockClient{
		queryInstantFunc: func(ctx context.Context, productKey string, metricInfos []client.MetricReqInfo) (*client.QueryInstantResponse, error) {
			return mockResp, nil
		},
	}

	st := NewStore()
	scrapeItem := config.ScrapeItem{
		ProductKey:      "cvm",
		ResourceIds:     []string{"uhost-123"},
		Metrics:         []string{"cpu_usage", "mem_usage"},
		PollIntervalSec: 60,
	}

	p := &Poller{
		client:          mock,
		store:           st,
		scrapeItems:     []config.ScrapeItem{scrapeItem},
		globalProjectId: "org-test",
		globalRegion:    "cn-bj2",
		staleMultiplier: 3,
		concurrency:     4,
	}

	testPollOnce(t, p, scrapeItem)

	// 验证两个指标都存入
	samples := st.GetAll()
	if len(samples) != 2 {
		t.Fatalf("expected 2 samples, got %d", len(samples))
	}

	// 验证值
	found := map[string]float64{}
	for _, s := range samples {
		found[s.Metric] = s.Value
	}
	if found["cpu_usage"] != 45.5 {
		t.Errorf("expected cpu_usage=45.5, got %f", found["cpu_usage"])
	}
	if found["mem_usage"] != 60.2 {
		t.Errorf("expected mem_usage=60.2, got %f", found["mem_usage"])
	}
}

func TestExpandMetricInfos_WithTags(t *testing.T) {
	scrapeItem := config.ScrapeItem{
		ProductKey:  "cvm",
		ResourceIds: []string{"uhost-1"},
		Metrics:     []string{"cpu_usage"},
		Tags: map[string][]string{
			"status": {"Running", "Stopped"},
		},
	}

	reqs := expandMetricInfos(scrapeItem)

	// 1 个资源 × 1 个指标 = 1 个请求项
	if len(reqs) != 1 {
		t.Fatalf("expected 1 metric request, got %d", len(reqs))
	}

	// 验证 TagList 正确转换
	req := reqs[0]
	if len(req.TagList) != 1 {
		t.Fatalf("expected 1 tag in TagList, got %d", len(req.TagList))
	}

	tag := req.TagList[0]
	if tag.Key != "status" {
		t.Errorf("expected tag key 'status', got %q", tag.Key)
	}
	if len(tag.Values) != 2 {
		t.Errorf("expected 2 tag values, got %d", len(tag.Values))
	}
	if tag.Values[0] != "Running" || tag.Values[1] != "Stopped" {
		t.Errorf("expected values [Running Stopped], got %v", tag.Values)
	}
}

func TestExpandMetricInfos_WithMultipleTags(t *testing.T) {
	scrapeItem := config.ScrapeItem{
		ProductKey:  "cvm",
		ResourceIds: []string{"uhost-1", "uhost-2"},
		Metrics:     []string{"cpu_usage"},
		Tags: map[string][]string{
			"status": {"Running"},
			"env":    {"prod", "staging"},
		},
	}

	reqs := expandMetricInfos(scrapeItem)

	// 2 个资源 × 1 个指标 = 2 个请求项
	if len(reqs) != 2 {
		t.Fatalf("expected 2 metric requests, got %d", len(reqs))
	}

	// 每个请求都应包含相同的 TagList（两个 tag key）
	for i, req := range reqs {
		if len(req.TagList) != 2 {
			t.Errorf("req[%d]: expected 2 tags in TagList, got %d", i, len(req.TagList))
		}

		// 验证 tagList 中包含 status 和 env
		foundKeys := make(map[string][]string)
		for _, tag := range req.TagList {
			foundKeys[tag.Key] = tag.Values
		}

		if values, ok := foundKeys["status"]; !ok {
			t.Errorf("req[%d]: expected 'status' tag", i)
		} else if len(values) != 1 || values[0] != "Running" {
			t.Errorf("req[%d]: expected status values [Running], got %v", i, values)
		}

		if values, ok := foundKeys["env"]; !ok {
			t.Errorf("req[%d]: expected 'env' tag", i)
		} else if len(values) != 2 {
			t.Errorf("req[%d]: expected 2 env values, got %d", i, len(values))
		}
	}
}

func TestExpandMetricInfos(t *testing.T) {
	scrapeItem := config.ScrapeItem{
		ProductKey:  "cvm",
		ResourceIds: []string{"uhost-1", "uhost-2"},
		Metrics:     []string{"cpu_usage", "mem_usage"},
	}

	reqs := expandMetricInfos(scrapeItem)

	// 期望 2 个资源 × 2 个指标 = 4 个请求项
	if len(reqs) != 4 {
		t.Fatalf("expected 4 metric requests, got %d", len(reqs))
	}

	// 验证笛卡尔积正确
	expectedCombos := map[string]bool{
		"uhost-1/cpu_usage": false,
		"uhost-1/mem_usage": false,
		"uhost-2/cpu_usage": false,
		"uhost-2/mem_usage": false,
	}

	for _, req := range reqs {
		key := req.ResourceId + "/" + req.Metric
		if _, exists := expectedCombos[key]; !exists {
			t.Errorf("unexpected combination: %s", key)
		}
		expectedCombos[key] = true
	}

	for combo, found := range expectedCombos {
		if !found {
			t.Errorf("missing expected combination: %s", combo)
		}
	}
}

func TestStore_PutAndGetAll(t *testing.T) {
	store := NewStore()

	now := time.Now().Unix()
	samples := []Sample{
		{
			ProductKey: "cvm",
			Metric:     "cpu_usage",
			ResourceId: "uhost-1",
			Value:      45.5,
			Timestamp:  now,
			StaleAt:    now + 180,
		},
		{
			ProductKey: "cvm",
			Metric:     "mem_usage",
			ResourceId: "uhost-1",
			Value:      60.2,
			Timestamp:  now,
			StaleAt:    now + 180,
		},
	}

	store.PutBatch(samples)

	retrieved := store.GetAll()
	if len(retrieved) != 2 {
		t.Fatalf("expected 2 samples, got %d", len(retrieved))
	}
}

func TestStore_Prune(t *testing.T) {
	store := NewStore()

	now := time.Now().Unix()

	// 插入一个已过期的样本
	staleSample := Sample{
		ProductKey: "cvm",
		Metric:     "cpu_usage",
		ResourceId: "uhost-1",
		Value:      10.0,
		Timestamp:  now - 200,
		StaleAt:    now - 100, // 已过期
	}
	store.Put(staleSample)

	// 插入一个未过期的样本
	freshSample := Sample{
		ProductKey: "cvm",
		Metric:     "mem_usage",
		ResourceId: "uhost-1",
		Value:      20.0,
		Timestamp:  now,
		StaleAt:    now + 100, // 未过期
	}
	store.Put(freshSample)

	// 清理前应有 2 个样本
	if len(store.GetAll()) != 1 {
		t.Fatalf("expected 1 non-stale sample before prune, got %d", len(store.GetAll()))
	}

	// 清理
	store.Prune()

	// 清理后只剩 1 个
	samples := store.GetAll()
	if len(samples) != 1 {
		t.Fatalf("expected 1 sample after prune, got %d", len(samples))
	}
	if samples[0].Metric != "mem_usage" {
		t.Errorf("expected mem_usage to remain, got %s", samples[0].Metric)
	}
}

func TestPoller_AllMetrics(t *testing.T) {
	// 模拟 GetProductMetrics 返回所有指标
	mockGetProductMetrics := func(ctx context.Context, productKey, projectId string) ([]string, error) {
		return []string{"cpu_usage", "mem_usage", "disk_usage"}, nil
	}

	// 模拟 QueryInstant 返回
	mockResp := &client.QueryInstantResponse{
		Data: client.QueryInstantData{
			List: []client.MetricInfo{
				{
					Metric: "cpu_usage",
					Results: []client.MetricValues{
						{
							ResourceId: "uhost-123",
							Values:     []client.MetricPoint{{Timestamp: time.Now().Unix(), Value: 45.5}},
						},
					},
				},
				{
					Metric: "mem_usage",
					Results: []client.MetricValues{
						{
							ResourceId: "uhost-123",
							Values:     []client.MetricPoint{{Timestamp: time.Now().Unix(), Value: 60.2}},
						},
					},
				},
				{
					Metric: "disk_usage",
					Results: []client.MetricValues{
						{
							ResourceId: "uhost-123",
							Values:     []client.MetricPoint{{Timestamp: time.Now().Unix(), Value: 75.0}},
						},
					},
				},
			},
		},
	}

	mock := &mockClient{
		getProductMetricsFunc: mockGetProductMetrics,
		queryInstantFunc: func(ctx context.Context, productKey string, metricInfos []client.MetricReqInfo) (*client.QueryInstantResponse, error) {
			return mockResp, nil
		},
	}

	st := NewStore()
	scrapeItem := config.ScrapeItem{
		ProductKey:      "cvm",
		ResourceIds:     []string{"uhost-123"},
		AllMetrics:      true, // 启用 all_metrics
		PollIntervalSec: 60,
	}

	p := &Poller{
		client:          mock,
		store:           st,
		scrapeItems:     []config.ScrapeItem{scrapeItem},
		globalProjectId: "org-test",
		globalRegion:    "cn-bj2",
		staleMultiplier: 3,
		concurrency:     4,
	}

	testPollOnce(t, p, scrapeItem)

	// 验证获取了 3 个指标的数据
	samples := st.GetAll()
	if len(samples) != 3 {
		t.Fatalf("expected 3 samples (all metrics), got %d", len(samples))
	}

	// 验证指标名称
	foundMetrics := make(map[string]bool)
	for _, s := range samples {
		foundMetrics[s.Metric] = true
	}

	expectedMetrics := []string{"cpu_usage", "mem_usage", "disk_usage"}
	for _, metric := range expectedMetrics {
		if !foundMetrics[metric] {
			t.Errorf("expected metric %s not found", metric)
		}
	}
}
