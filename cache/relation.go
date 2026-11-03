package cache

import (
	"context"
	"maps"
	"slices"
	"sync"

	"go.uber.org/zap"

	"cloudwatch-exporter/config"
)

// relatedTarget 关联资源采集目标：每个「源采集项 × 关联产品」派生一个，
// 键是「源键/关联产品」（如 ulb/org-a/cn-bj2/eip）。
type relatedTarget struct {
	// Key 目标键：源采集项的（产品/项目/地域）+ 关联产品
	Key string
	// Item 关联产品的采集项：全指标，别名沿用源采集项
	Item config.ScrapeItem
	// sources 该源键下把关联产品列入 related_resources 的采集项
	sources []config.ScrapeItem
}

// buildTargets 由 [[scrape]] 的 related_resources 直接派生关联采集目标
func buildTargets(items []config.ScrapeItem) []relatedTarget {
	byKey := make(map[string]*relatedTarget)

	for _, item := range items {
		sourceKey := config.ScrapeKey(item.ProductKey, item.ProjectId, item.Region)
		for _, relatedProduct := range item.RelatedResources {
			// 目标键 = 源键/关联产品，如 ulb/org-a/cn-bj2/eip
			key := sourceKey + "/" + relatedProduct
			target, ok := byKey[key]
			if !ok {
				target = &relatedTarget{
					Key: key,
					Item: config.ScrapeItem{
						ProductKey: relatedProduct,
						AllMetrics: true, // 关联资源取该产品全部指标
						// 资源范围不在配置里，运行时从关联关系缓存解析
						AllResourceId: true,
						ProjectId:     item.ProjectId,
						Region:        item.Region,
						// 别名沿用源采集项：改 source_resource_id 等名字的配置写在源上
						LabelAliases: item.LabelAliases,
					},
				}
				byKey[key] = target
			}
			// 同一源键拆多条时共用一个目标，源范围取并集
			target.sources = append(target.sources, item)
		}
	}

	// 按键排序，顺序稳定
	targets := make([]relatedTarget, 0, len(byKey))
	for _, key := range slices.Sorted(maps.Keys(byKey)) {
		targets = append(targets, *byKey[key])
	}
	return targets
}

// warnOverlap 提示「同一产品既被普通采集又被当作关联资源采集」
func warnOverlap(items []config.ScrapeItem, log *zap.SugaredLogger) {
	normal := make(map[string]struct{}, len(items))
	for _, item := range items {
		normal[config.ScrapeKey(item.ProductKey, item.ProjectId, item.Region)] = struct{}{}
	}

	// 同一关联产品只提示一次
	warned := make(map[string]struct{})
	for _, target := range buildTargets(items) {
		key := config.ScrapeKey(target.Item.ProductKey, target.Item.ProjectId, target.Item.Region)
		if _, ok := normal[key]; !ok {
			continue
		}
		if _, ok := warned[key]; ok {
			continue
		}
		warned[key] = struct{}{}
		log.Warnf("related_resources: 关联产品 %s（project=%s, region=%s）已有独立的 [[scrape]] 配置，"+
			"同一资源会产生两组序列（关联采集的那组多一个 %s label），建议二选一",
			target.Item.ProductKey, target.Item.ProjectId, target.Item.Region, config.DerivedSourceResourceIDLabel)
	}
}

// relationCache 关联资源关系缓存：目标键（源键/关联产品）-> 该目标的关联数据。
type relationCache struct {
	client Client
	log    *zap.SugaredLogger

	mu sync.RWMutex
	// entries 目标键 -> 关联数据
	entries map[string]*relationEntry
}

// relationEntry 某个关联目标的关联数据
type relationEntry struct {
	// ids 要采集的关联资源 ID（已排序去重）
	ids []string
	// sourceOf 关联资源 ID -> 源资源 ID
	sourceOf map[string]string
}

func newRelationCache(cli Client, log *zap.SugaredLogger) *relationCache {
	return &relationCache{
		client:  cli,
		log:     log,
		entries: make(map[string]*relationEntry),
	}
}

// sync 同步关联资源关系缓存：源资源范围取并集后只调一次接口。
// 任一步失败保留该目标上一份数据。
func (c *relationCache) sync(ctx context.Context, targets []relatedTarget, products *productCache, resources *resourceCache) {
	for _, target := range targets {
		relatedType, err := products.typeFor(target.Item.ProductKey)
		if err != nil {
			c.log.Errorf(" related resources: %v (target=%s), keep previous cache", err, target.Key)
			continue
		}

		source := target.sources[0] // sources 非空，各条（产品/项目/地域）相同
		sourceType, err := products.typeFor(source.ProductKey)
		if err != nil {
			c.log.Errorf(" related resources: %v (source=%s), keep previous cache", err, source.ProductKey)
			continue
		}

		sourceIds, ok := sourceScope(target.sources, resources)
		if !ok {
			c.log.Warnf(" related resources: 源资源列表尚未就绪，跳过本轮: source=%s/%s/%s",
				source.ProductKey, source.ProjectId, source.Region)
			continue
		}

		relatedIds := make(map[string]struct{})
		sourceOf := make(map[string]string) // 关联资源 ID -> 源资源 ID

		if len(sourceIds) == 0 {
			// 源产品下没有资源，跳过查询
			c.log.Debugf(" related resources: 源产品 %s 下无资源，跳过: project=%s, region=%s",
				source.ProductKey, source.ProjectId, source.Region)
		} else {
			bySource, err := c.client.ListRelatedResources(ctx, source.ProjectId, source.Region, sourceType, relatedType, sourceIds)
			if err != nil {
				c.log.Errorf(" related resources: list failed (source=%s, related=%s): %v, keep previous cache",
					source.ProductKey, target.Item.ProductKey, err)
				continue
			}

			// 按源资源 ID 排序合并，归属取排序在前的源资源
			for _, sourceId := range slices.Sorted(maps.Keys(bySource)) {
				for _, relatedResourceId := range bySource[sourceId] {
					relatedIds[relatedResourceId] = struct{}{}
					if _, exists := sourceOf[relatedResourceId]; !exists {
						sourceOf[relatedResourceId] = sourceId
					}
				}
			}
		}

		c.replace(target.Key, slices.Sorted(maps.Keys(relatedIds)), sourceOf)

		c.log.Debugf(" synced %d related resources for %s (sources=%d, target=%s)",
			len(relatedIds), target.Item.ProductKey, len(target.sources), target.Key)
	}
}

// sourceScope 汇总同一目标下各源采集项的源资源范围（并集，已排序）。
// 第二个返回值表示范围是否已就绪；返回空列表是合法结果。
func sourceScope(sources []config.ScrapeItem, resources *resourceCache) ([]string, bool) {
	idSet := make(map[string]struct{})
	for _, source := range sources {
		ids, ok := resourceIdsFor(source, resources)
		if !ok {
			return nil, false
		}
		for _, id := range ids {
			idSet[id] = struct{}{}
		}
	}
	return slices.Sorted(maps.Keys(idSet)), true
}

// resourceIdsFor 取源资源 ID 列表，规则与采集侧一致：all_resource_id 时优先用资源清单缓存
// （清单为空或还没同步时退回显式 resource_ids），否则用配置里显式写的 resource_ids。
// 第二个返回值表示范围是否已就绪；返回空列表是合法结果。
func resourceIdsFor(source config.ScrapeItem, resources *resourceCache) ([]string, bool) {
	if !source.AllResourceId {
		return source.ResourceIds, true
	}

	ids, ok := resources.ids(config.ScrapeKey(source.ProductKey, source.ProjectId, source.Region))
	if ok && len(ids) > 0 {
		return ids, true
	}
	if len(source.ResourceIds) > 0 {
		return source.ResourceIds, true
	}
	return ids, ok
}

// replace 整体替换某个关联目标的关联数据
func (c *relationCache) replace(key string, ids []string, sourceOf map[string]string) {
	c.mu.Lock()
	defer c.mu.Unlock()

	c.entries[key] = &relationEntry{ids: ids, sourceOf: sourceOf}
}

// resourceIds 取某个关联目标要采集的关联资源 ID 列表；
// 第二个返回值表示该目标是否已同步过，返回空列表是合法结果。
func (c *relationCache) resourceIds(key string) ([]string, bool) {
	c.mu.RLock()
	defer c.mu.RUnlock()

	entry, ok := c.entries[key]
	if !ok {
		return nil, false
	}
	return entry.ids, true
}

// sourceOf 查关联资源所属的源资源 ID；查不到返回空串
func (c *relationCache) sourceOf(key, relatedResourceId string) string {
	c.mu.RLock()
	defer c.mu.RUnlock()

	entry, ok := c.entries[key]
	if !ok {
		return ""
	}
	return entry.sourceOf[relatedResourceId]
}
