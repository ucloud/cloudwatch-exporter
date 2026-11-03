package cache

import (
	"testing"

	"go.uber.org/zap"

	"cloudwatch-exporter/client"
)

// 资源名索引：replace 时按 ID 登记名字，供关联资源翻 source_resource_name
func TestResourceCache_Names(t *testing.T) {
	c := newResourceCache(nil, zap.NewNop().Sugar())
	c.replace("ulb/org-a/cn-bj2", []client.ResourceItem{
		{ResourceId: "ulb-1", Name: "生产环境负载均衡"},
		{ResourceId: "ulb-2", Name: "测试环境负载均衡"},
		{ResourceId: "ulb-3"}, // 上游没给名字
	})

	if name, ok := c.name("ulb-1"); !ok || name != "生产环境负载均衡" {
		t.Errorf("expected ulb-1 name, got %q ok=%v", name, ok)
	}
	if name, ok := c.name("ulb-2"); !ok || name != "测试环境负载均衡" {
		t.Errorf("expected ulb-2 name, got %q ok=%v", name, ok)
	}
	// 没名字的资源查不到名字（但仍在资源清单里）
	if name, ok := c.name("ulb-3"); ok {
		t.Errorf("expected no name for ulb-3, got %q", name)
	}
	// 完全没见过的 ID
	if name, ok := c.name("ulb-404"); ok {
		t.Errorf("expected no name for an unknown id, got %q", name)
	}
}

// 重新同步时清掉该键上一轮的名字
func TestResourceCache_ReplaceClearsStaleNames(t *testing.T) {
	c := newResourceCache(nil, zap.NewNop().Sugar())
	c.replace("ulb/org-a/cn-bj2", []client.ResourceItem{
		{ResourceId: "ulb-1", Name: "旧名字"},
		{ResourceId: "ulb-2", Name: "要被删掉的"},
	})

	// 第二轮：ulb-2 没了，ulb-1 改名
	c.replace("ulb/org-a/cn-bj2", []client.ResourceItem{
		{ResourceId: "ulb-1", Name: "新名字"},
	})

	if name, ok := c.name("ulb-1"); !ok || name != "新名字" {
		t.Errorf("expected the refreshed name, got %q ok=%v", name, ok)
	}
	if name, ok := c.name("ulb-2"); ok {
		t.Errorf("expected the deleted resource's name to be dropped, got %q", name)
	}
}

// ids 按（产品, 项目, 地域）隔离，name 按资源 ID 全局可达（关联资源标注要用源资源名）
func TestResourceCache_IdsAndNamesAreSeparate(t *testing.T) {
	c := newResourceCache(nil, zap.NewNop().Sugar())
	c.replace("ulb/org-a/cn-bj2", []client.ResourceItem{
		{ResourceId: "ulb-1", Name: "生产环境负载均衡"},
	})

	ids, ok := c.ids("ulb/org-a/cn-bj2")
	if !ok || len(ids) != 1 || ids[0] != "ulb-1" {
		t.Fatalf("expected [ulb-1], got %v ok=%v", ids, ok)
	}
	// 另一个地域没同步过
	if _, ok := c.ids("ulb/org-a/cn-bj3"); ok {
		t.Error("expected an unsynced key to report ok=false")
	}
	// 名字按资源 ID 查，不受三元组限制
	if name, ok := c.name("ulb-1"); !ok || name != "生产环境负载均衡" {
		t.Errorf("expected the name to be globally reachable, got %q ok=%v", name, ok)
	}
}
