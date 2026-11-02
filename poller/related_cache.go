package poller

import (
	"strings"
	"sync"
)

// relatedCache 关联资源关系缓存：正向「关联目标 -> 关联资源 ID」，
// 反向「关联目标/关联资源ID -> 源资源 ID」。
type relatedCache struct {
	mu sync.RWMutex
	// relatedIds 关联目标 -> 要采集的关联资源 ID
	relatedIds map[string][]string
	// sourceIdByRelatedId 关联目标/关联资源ID -> 源资源 ID
	sourceIdByRelatedId map[string]string
}

func newRelatedCache() *relatedCache {
	return &relatedCache{
		relatedIds:          make(map[string][]string),
		sourceIdByRelatedId: make(map[string]string),
	}
}

// replace 整体替换某个关联目标的资源列表与反向索引
// （反向索引先按前缀清掉旧键，避免上一轮归属关系残留）。
func (c *relatedCache) replace(key string, ids []string, reverse map[string]string) {
	c.mu.Lock()
	defer c.mu.Unlock()

	c.relatedIds[key] = ids
	prefix := key + "/"
	for k := range c.sourceIdByRelatedId {
		if strings.HasPrefix(k, prefix) {
			delete(c.sourceIdByRelatedId, k)
		}
	}
	for relatedResourceId, sourceResourceId := range reverse {
		c.sourceIdByRelatedId[relatedSourceIndexKey(key, relatedResourceId)] = sourceResourceId
	}
}

// ids 取某个关联目标要采集的关联资源 ID 列表
func (c *relatedCache) ids(key string) []string {
	c.mu.RLock()
	defer c.mu.RUnlock()
	return c.relatedIds[key]
}

// sourceOf 查关联资源所属的源资源 ID；查不到返回空串
func (c *relatedCache) sourceOf(key, relatedResourceId string) string {
	c.mu.RLock()
	defer c.mu.RUnlock()
	return c.sourceIdByRelatedId[relatedSourceIndexKey(key, relatedResourceId)]
}

// relatedSourceKey 关联资源缓存键：关联产品/项目/地域
func relatedSourceKey(relatedProductKey, projectId, region string) string {
	return relatedProductKey + "/" + projectId + "/" + region
}

// relatedSourceIndexKey 反向索引键：关联资源缓存键 + 关联资源 ID
func relatedSourceIndexKey(relatedKey, relatedResourceId string) string {
	return relatedKey + "/" + relatedResourceId
}
