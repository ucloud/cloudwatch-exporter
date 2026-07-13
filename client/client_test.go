package client

import (
	"context"
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"testing"
	"time"
)

func TestNewClient(t *testing.T) {
	client, err := NewClient(
		"https://api.ucloud.cn",
		"test_public",
		"test_private",
		5000,
	)

	if err != nil {
		t.Fatalf("NewClient failed: %v", err)
	}
	if client == nil {
		t.Fatal("expected non-nil client")
	}
	if client.endpoint != "https://api.ucloud.cn" {
		t.Errorf("expected endpoint https://api.ucloud.cn, got %s", client.endpoint)
	}
	if client.timeout != 5000*time.Millisecond {
		t.Errorf("expected timeout 5000ms, got %v", client.timeout)
	}
}

func TestQueryInstant_Success(t *testing.T) {
	mockResp := QueryInstantResponse{
		Data: QueryInstantData{
			List: []MetricInfo{
				{
					Metric: "cpu_usage",
					Results: []MetricValues{
						{
							ResourceId: "uhost-123",
							Values: []MetricPoint{
								{Timestamp: 1720800000, Value: 45.5},
							},
						},
					},
				},
			},
		},
	}

	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.Method != http.MethodPost {
			t.Errorf("expected POST, got %s", r.Method)
		}

		// 模拟成功响应
		w.Header().Set("Content-Type", "application/json")
		w.WriteHeader(http.StatusOK)
		json.NewEncoder(w).Encode(mockResp)
	}))
	defer server.Close()

	client, err := NewClient(
		server.URL,
		"test_public",
		"test_private",
		5000,
	)
	if err != nil {
		t.Fatalf("NewClient failed: %v", err)
	}

	metricInfos := []MetricReqInfo{
		{
			Metric:     "cpu_usage",
			ResourceId: "uhost-123",
		},
	}

	ctx := context.Background()
	resp, err := client.QueryInstant(ctx, "cvm", "org-test", "cn-bj2", metricInfos)
	if err != nil {
		t.Fatalf("QueryInstant failed: %v", err)
	}

	if len(resp.Data.List) != 1 {
		t.Fatalf("expected 1 metric, got %d", len(resp.Data.List))
	}
	if resp.Data.List[0].Metric != "cpu_usage" {
		t.Errorf("expected metric cpu_usage, got %s", resp.Data.List[0].Metric)
	}
	if len(resp.Data.List[0].Results) != 1 {
		t.Fatalf("expected 1 result, got %d", len(resp.Data.List[0].Results))
	}
	if len(resp.Data.List[0].Results[0].Values) != 1 {
		t.Fatalf("expected 1 value, got %d", len(resp.Data.List[0].Results[0].Values))
	}
	if resp.Data.List[0].Results[0].Values[0].Value != 45.5 {
		t.Errorf("expected value 45.5, got %f", resp.Data.List[0].Results[0].Values[0].Value)
	}
}

func TestQueryInstant_HTTPError(t *testing.T) {
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.WriteHeader(http.StatusInternalServerError)
	}))
	defer server.Close()

	client, err := NewClient(
		server.URL,
		"test_public",
		"test_private",
		5000,
	)
	if err != nil {
		t.Fatalf("NewClient failed: %v", err)
	}

	metricInfos := []MetricReqInfo{
		{
			Metric:     "cpu_usage",
			ResourceId: "uhost-123",
		},
	}

	ctx := context.Background()
	_, err = client.QueryInstant(ctx, "cvm", "org-test", "cn-bj2", metricInfos)
	if err == nil {
		t.Fatal("expected error for HTTP 500")
	}
}

func TestQueryInstant_EmptyMetrics(t *testing.T) {
	client, err := NewClient(
		"https://api.ucloud.cn",
		"test_public",
		"test_private",
		5000,
	)
	if err != nil {
		t.Fatalf("NewClient failed: %v", err)
	}

	ctx := context.Background()
	_, err = client.QueryInstant(ctx, "cvm", "org-test", "cn-bj2", []MetricReqInfo{})
	if err == nil {
		t.Fatal("expected error for empty metrics")
	}
}

func TestSplitBatches(t *testing.T) {
	client, err := NewClient(
		"https://api.ucloud.cn",
		"test_public",
		"test_private",
		5000,
	)
	if err != nil {
		t.Fatalf("NewClient failed: %v", err)
	}

	metrics := []MetricReqInfo{
		{Metric: "m1", ResourceId: "r1"},
		{Metric: "m2", ResourceId: "r2"},
		{Metric: "m3", ResourceId: "r3"},
		{Metric: "m4", ResourceId: "r4"},
		{Metric: "m5", ResourceId: "r5"},
		{Metric: "m6", ResourceId: "r6"},
		{Metric: "m7", ResourceId: "r7"},
		{Metric: "m8", ResourceId: "r8"},
		{Metric: "m9", ResourceId: "r9"},
		{Metric: "m10", ResourceId: "r10"},
		{Metric: "m11", ResourceId: "r11"},
		{Metric: "m12", ResourceId: "r12"},
	}

	batches := client.splitBatches(metrics)

	// 期望分成 2 批：[10, 2] (batchMax 固定为 10)
	if len(batches) != 2 {
		t.Fatalf("expected 2 batches, got %d", len(batches))
	}
	if len(batches[0]) != 10 {
		t.Errorf("expected first batch size 10, got %d", len(batches[0]))
	}
	if len(batches[1]) != 2 {
		t.Errorf("expected second batch size 2, got %d", len(batches[1]))
	}
}
