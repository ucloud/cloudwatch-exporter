package poller

import (
	"testing"

	"cloudwatch-exporter/client"
)

// 资源名索引：replace 时按 ID 登记名字，供关联资源翻 source_resource_name
func TestResourceCache_Names(t *testing.T) {
	c := newResourceCache()
	c.replace("ulb", "org-a", "cn-bj2", []client.ResourceItem{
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
	// 没名字的资源不登记，查不到
	if name, ok := c.name("ulb-3"); ok {
		t.Errorf("expected no name for ulb-3, got %q", name)
	}
	// 完全没见过的 ID
	if name, ok := c.name("ulb-404"); ok {
		t.Errorf("expected no name for an unknown id, got %q", name)
	}
}

// 重新同步时，该键上一轮的名字要被清掉，避免资源删除后留下过期名字
func TestResourceCache_ReplaceClearsStaleNames(t *testing.T) {
	c := newResourceCache()
	c.replace("ulb", "org-a", "cn-bj2", []client.ResourceItem{
		{ResourceId: "ulb-1", Name: "旧名字"},
		{ResourceId: "ulb-2", Name: "要被删掉的"},
	})

	// 第二轮：ulb-2 没了，ulb-1 改名
	c.replace("ulb", "org-a", "cn-bj2", []client.ResourceItem{
		{ResourceId: "ulb-1", Name: "新名字"},
	})

	if name, ok := c.name("ulb-1"); !ok || name != "新名字" {
		t.Errorf("expected the refreshed name, got %q ok=%v", name, ok)
	}
	if name, ok := c.name("ulb-2"); ok {
		t.Errorf("expected the deleted resource's name to be dropped, got %q", name)
	}
}

// 资源名索引与资源 ID 列表各自独立：不配 all_resource_id 时 ID 列表查不到，
// 但同名键下的名字仍然可用（名字来自同一次 ListAllResources）
func TestResourceCache_IdsAndNamesAreSeparate(t *testing.T) {
	c := newResourceCache()
	c.replace("ulb", "org-a", "cn-bj2", []client.ResourceItem{
		{ResourceId: "ulb-1", Name: "生产环境负载均衡"},
	})

	ids, ok := c.ids("ulb", "org-a", "cn-bj2")
	if !ok || len(ids) != 1 || ids[0] != "ulb-1" {
		t.Fatalf("expected [ulb-1], got %v ok=%v", ids, ok)
	}
	// 另一个地域没同步过
	if _, ok := c.ids("ulb", "org-a", "cn-bj3"); ok {
		t.Error("expected an unsynced key to report ok=false")
	}
	// 名字是全局索引，不受三元组限制
	if name, ok := c.name("ulb-1"); !ok || name != "生产环境负载均衡" {
		t.Errorf("expected the name to be globally reachable, got %q ok=%v", name, ok)
	}
}
