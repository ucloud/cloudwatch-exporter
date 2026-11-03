package cache

import (
	"context"
	"sort"
	"sync"

	"go.uber.org/zap"

	"cloudwatch-exporter/client"
	"cloudwatch-exporter/config"
)

// resourceCache 资源清单缓存：（产品/项目/地域）-> （资源 ID -> 资源名）。
type resourceCache struct {
	client Client
	log    *zap.SugaredLogger

	mu sync.RWMutex
	// namesByScope （产品/项目/地域）-> （资源 ID -> 资源名）
	namesByScope map[string]map[string]string
}

func newResourceCache(cli Client, log *zap.SugaredLogger) *resourceCache {
	return &resourceCache{client: cli, log: log, namesByScope: make(map[string]map[string]string)}
}

// sync 同步资源清单，并校验显式配置的 resource_ids
func (c *resourceCache) sync(ctx context.Context, items []config.ScrapeItem) {
	type syncKey struct {
		productKey string
		projectId  string
		region     string
	}
	seen := make(map[syncKey]bool)
	var toSync []syncKey

	for _, item := range items {
		if !needResourceList(item) {
			continue
		}
		key := syncKey{item.ProductKey, item.ProjectId, item.Region}
		if !seen[key] {
			seen[key] = true
			toSync = append(toSync, key)
		}
	}

	for _, key := range toSync {
		resources, err := c.client.ListAllResources(ctx, key.productKey, key.projectId, key.region)
		if err != nil {
			c.log.Errorf("failed to list resources for %s/%s/%s: %v", key.productKey, key.projectId, key.region, err)
			continue
		}
		c.replace(config.ScrapeKey(key.productKey, key.projectId, key.region), resources)
		c.log.Debugf("synced %d resources for product_key=%s, project=%s, region=%s",
			len(resources), key.productKey, key.projectId, key.region)
	}

	c.checkConfiguredResourceIds(items)
}

// checkConfiguredResourceIds 校验显式配置的 resource_ids 是否真实存在。
// 只在拿到该（产品, 项目, 地域）的资源清单时才比对。
func (c *resourceCache) checkConfiguredResourceIds(items []config.ScrapeItem) {
	for _, item := range items {
		if len(item.ResourceIds) == 0 {
			continue
		}
		known, ok := c.ids(config.ScrapeKey(item.ProductKey, item.ProjectId, item.Region))
		if !ok {
			continue
		}
		knownSet := make(map[string]struct{}, len(known))
		for _, id := range known {
			knownSet[id] = struct{}{}
		}

		var missing []string
		for _, id := range item.ResourceIds {
			if _, ok := knownSet[id]; !ok {
				missing = append(missing, id)
			}
		}
		if len(missing) == 0 {
			continue
		}
		sort.Strings(missing)

		c.log.Warnf("scrape %s (project=%s, region=%s): 配置的 resource_ids 里有 %d 个在资源清单中不存在，这些资源不会产生任何指标: %v",
			item.ProductKey, item.ProjectId, item.Region, len(missing), missing)
	}
}

// needResourceList 判断某个 scrape item 是否需要拉取资源清单
func needResourceList(item config.ScrapeItem) bool {
	return item.AllResourceId || len(item.RelatedResources) > 0
}

// replace 用一份新的资源清单整体替换某个（产品, 项目, 地域）的缓存
func (c *resourceCache) replace(key string, resources []client.ResourceItem) {
	names := make(map[string]string, len(resources))
	for _, r := range resources {
		names[r.ResourceId] = r.Name
	}

	c.mu.Lock()
	defer c.mu.Unlock()

	c.namesByScope[key] = names
}

// ids 取某个（产品, 项目, 地域）键下的资源 ID 列表（已排序）。
// 第二个返回值表示该键是否已同步过；返回空列表是合法结果。
func (c *resourceCache) ids(key string) ([]string, bool) {
	c.mu.RLock()
	defer c.mu.RUnlock()

	names, ok := c.namesByScope[key]
	if !ok {
		return nil, false
	}

	ids := make([]string, 0, len(names))
	for id := range names {
		ids = append(ids, id)
	}
	sort.Strings(ids)
	return ids, true
}

// name 查资源名，查不到返回 false
func (c *resourceCache) name(resourceId string) (string, bool) {
	c.mu.RLock()
	defer c.mu.RUnlock()

	for _, names := range c.namesByScope {
		if name := names[resourceId]; name != "" {
			return name, true
		}
	}
	return "", false
}
