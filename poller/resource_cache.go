package poller

import (
	"sort"
	"sync"

	"cloudwatch-exporter/client"
)

// resourceCache 资源清单缓存：（产品/项目/地域）-> 资源 ID 集合，
// 另存一份资源 ID -> 资源名索引（供关联资源标注 source_resource_name）。
type resourceCache struct {
	mu sync.RWMutex
	// resourceIds （产品/项目/地域）-> 资源 ID 集合
	resourceIds map[string]map[string]struct{}
	// resourceNames 资源 ID -> 资源名（资源 ID 全局唯一，直接做键）
	resourceNames map[string]string
}

func newResourceCache() *resourceCache {
	return &resourceCache{
		resourceIds:   make(map[string]map[string]struct{}),
		resourceNames: make(map[string]string),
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
	for id := range c.resourceIds[key] {
		delete(c.resourceNames, id)
	}
	c.resourceIds[key] = set
	for id, name := range fresh {
		c.resourceNames[id] = name
	}
	c.mu.Unlock()
}

// ids 取某个（产品, 项目, 地域）的资源 ID 列表（已排序）。
// 第二个返回值表示该键是否已同步过；返回空列表是合法结果。
func (c *resourceCache) ids(productKey, projectId, region string) ([]string, bool) {
	c.mu.RLock()
	set, ok := c.resourceIds[resourceCacheKey(productKey, projectId, region)]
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
	name, ok := c.resourceNames[resourceId]
	c.mu.RUnlock()
	return name, ok
}

// resourceCacheKey 构建资源缓存键：productKey/projectId/region 三元组
func resourceCacheKey(productKey, projectId, region string) string {
	return productKey + "/" + projectId + "/" + region
}
