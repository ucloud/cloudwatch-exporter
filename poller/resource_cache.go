package poller

import (
	"sort"
	"sync"

	"cloudwatch-exporter/client"
)

// resourceCache 资源清单缓存：productKey/projectId/region -> 资源集合。
//
// 供 all_resource_id=true 的 scrape 使用，由 ListAllResources 按
// sync_resources_interval_sec 周期刷新。
//
// 除了资源 ID，还维护一份 ID -> 资源名的全局索引，供关联资源指标把
// source_resource_id 翻成 source_resource_name。
type resourceCache struct {
	mu    sync.RWMutex
	items map[string]map[string]struct{}
	// names 资源 ID -> 资源名。资源 ID 自带产品前缀（ulb-xxx / eip-xxx）且全局唯一，
	// 所以不再按三元组分层，直接用 ID 做键即可。
	names map[string]string
}

func newResourceCache() *resourceCache {
	return &resourceCache{
		items: make(map[string]map[string]struct{}),
		names: make(map[string]string),
	}
}

// replace 用一份新的资源清单替换某个（产品, 项目, 地域）的缓存
func (c *resourceCache) replace(productKey, projectId, region string, resources []client.ResourceItem) {
	key := resourceCacheKey(productKey, projectId, region)

	set := make(map[string]struct{}, len(resources))
	fresh := make(map[string]string, len(resources))
	for _, r := range resources {
		set[r.ResourceId] = struct{}{}
		if r.Name != "" {
			fresh[r.ResourceId] = r.Name
		}
	}

	c.mu.Lock()
	// 先清掉该键上一轮登记的名字，避免资源被删除后留下过期名字
	for id := range c.items[key] {
		delete(c.names, id)
	}
	c.items[key] = set
	for id, name := range fresh {
		c.names[id] = name
	}
	c.mu.Unlock()
}

// ids 取某个（产品, 项目, 地域）的资源 ID 列表（已排序）。
//
// 第二个返回值表示该键是否已同步过：false 说明资源清单还没同步出来，
// 调用方应跳过本轮，而不是退化成「查询全部」。
// 注意返回空列表是合法结果（该产品下确实没有资源），调用方不应把它当成「全部」。
func (c *resourceCache) ids(productKey, projectId, region string) ([]string, bool) {
	c.mu.RLock()
	set, ok := c.items[resourceCacheKey(productKey, projectId, region)]
	c.mu.RUnlock()
	if !ok {
		return nil, false
	}

	ids := make([]string, 0, len(set))
	for id := range set {
		ids = append(ids, id)
	}
	sort.Strings(ids)
	return ids, true
}

// name 查资源名。资源清单没同步过、或上游没返回名字时返回 false。
func (c *resourceCache) name(resourceId string) (string, bool) {
	c.mu.RLock()
	name, ok := c.names[resourceId]
	c.mu.RUnlock()
	return name, ok
}

// resourceCacheKey 构建资源缓存键：productKey/projectId/region 三元组
func resourceCacheKey(productKey, projectId, region string) string {
	return productKey + "/" + projectId + "/" + region
}
