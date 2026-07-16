package client

import (
	"context"
	"encoding/json"
	"fmt"
	"net/http"
	"net/http/httptest"
	"testing"
	"time"

	"go.uber.org/zap"
)

func TestNewClient(t *testing.T) {
	client, err := NewClient(
		"https://api.ucloud.cn",
		"test_public",
		"test_private",
		5000,
		zap.NewNop().Sugar(),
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
					Metric:     "cpu_usage",
					ResourceId: "uhost-123",
					Results: []MetricResult{
						{Timestamp: 1720800000, Value: 45.5},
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
		zap.NewNop().Sugar(),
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
	if resp.Data.List[0].Results[0].Value != 45.5 {
		t.Errorf("expected value 45.5, got %f", resp.Data.List[0].Results[0].Value)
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
		zap.NewNop().Sugar(),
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
		zap.NewNop().Sugar(),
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

func TestListResource_Success(t *testing.T) {
	mockResp := ListResourceResponse{
		Data: ListResourceData{
			List: []ResourceItem{
				{ResourceId: "uhost-001"},
				{ResourceId: "uhost-002"},
				{ResourceId: "uhost-003"},
			},
			Total: 3,
		},
	}

	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.Method != http.MethodPost {
			t.Errorf("expected POST, got %s", r.Method)
		}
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
		zap.NewNop().Sugar(),
	)
	if err != nil {
		t.Fatalf("NewClient failed: %v", err)
	}

	ctx := context.Background()
	resp, err := client.ListResource(ctx, "uhost", "org-test", "cn-bj2", 200, 0)
	if err != nil {
		t.Fatalf("ListResource failed: %v", err)
	}

	if resp.Data.Total != 3 {
		t.Errorf("expected total 3, got %d", resp.Data.Total)
	}
	if len(resp.Data.List) != 3 {
		t.Errorf("expected 3 items, got %d", len(resp.Data.List))
	}
	if resp.Data.List[0].ResourceId != "uhost-001" {
		t.Errorf("expected uhost-001, got %s", resp.Data.List[0].ResourceId)
	}
}

func TestListAllResources_Pagination(t *testing.T) {
	// 模拟分页：共 450 条，分 3 页返回
	callCount := 0
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		callCount++

		var reqBody ListResourceRequest
		json.NewDecoder(r.Body).Decode(&reqBody)

		// 根据 offset 返回不同页
		list := make([]ResourceItem, 0)
		startId := reqBody.Offset + 1
		endId := min(startId+199, 450)
		for i := startId; i <= endId; i++ {
			list = append(list, ResourceItem{
				ResourceId: fmt.Sprintf("uhost-%03d", i),
			})
		}

		resp := ListResourceResponse{
			Data: ListResourceData{
				List:  list,
				Total: 450,
			},
		}

		w.Header().Set("Content-Type", "application/json")
		w.WriteHeader(http.StatusOK)
		json.NewEncoder(w).Encode(resp)
	}))
	defer server.Close()

	client, err := NewClient(
		server.URL,
		"test_public",
		"test_private",
		5000,
		zap.NewNop().Sugar(),
	)
	if err != nil {
		t.Fatalf("NewClient failed: %v", err)
	}

	ctx := context.Background()
	ids, err := client.ListAllResources(ctx, "uhost", "org-test", "cn-bj2")
	if err != nil {
		t.Fatalf("ListAllResources failed: %v", err)
	}

	if len(ids) != 450 {
		t.Errorf("expected 450 resource IDs, got %d", len(ids))
	}
	if ids[0] != "uhost-001" {
		t.Errorf("expected uhost-001, got %s", ids[0])
	}
	if ids[449] != "uhost-450" {
		t.Errorf("expected uhost-450, got %s", ids[449])
	}
	if callCount != 3 {
		t.Errorf("expected 3 API calls, got %d", callCount)
	}
}

