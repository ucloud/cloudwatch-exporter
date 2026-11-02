package poller

import (
	"strings"
	"sync"
)

// relatedCache 关联资源关系缓存，分正反两个方向：
//
//	resources   relatedSourceKey -> 关联资源 ID 列表（已排序去重）：决定「采谁」
//	sourceIndex relatedSourceKey/关联资源ID -> 源资源 ID：决定给样本打哪个
//	            source_resource_id（采集回来的关联资源样本本身不知道自己的归属）
type relatedCache struct {
	mu          sync.RWMutex
	resources   map[string][]string
	sourceIndex map[string]string
}

func newRelatedCache() *relatedCache {
	return &relatedCache{
		resources:   make(map[string][]string),
		sourceIndex: make(map[string]string),
	}
}

// replace 整体替换某个关联目标的资源列表与反向索引。
//
// 反向索引先按前缀清掉该目标的旧键再写新键，避免上一轮的归属关系残留
// （否则同步失败或关系变化后，label 可能指向已经不存在的源资源）。
func (c *relatedCache) replace(key string, ids []string, reverse map[string]string) {
	c.mu.Lock()
	defer c.mu.Unlock()

	c.resources[key] = ids
	prefix := key + "/"
	for k := range c.sourceIndex {
		if strings.HasPrefix(k, prefix) {
			delete(c.sourceIndex, k)
		}
	}
	for relatedResourceId, sourceResourceId := range reverse {
		c.sourceIndex[relatedSourceIndexKey(key, relatedResourceId)] = sourceResourceId
	}
}

// ids 取某个关联目标要采集的关联资源 ID 列表
func (c *relatedCache) ids(key string) []string {
	c.mu.RLock()
	defer c.mu.RUnlock()
	return c.resources[key]
}

// sourceOf 查关联资源所属的源资源 ID；查不到返回空串
func (c *relatedCache) sourceOf(key, relatedResourceId string) string {
	c.mu.RLock()
	defer c.mu.RUnlock()
	return c.sourceIndex[relatedSourceIndexKey(key, relatedResourceId)]
}

// relatedSourceKey 关联资源缓存键：关联产品/项目/地域
func relatedSourceKey(relatedProductKey, projectId, region string) string {
	return relatedProductKey + "/" + projectId + "/" + region
}

// relatedSourceIndexKey 反向索引键：关联资源缓存键 + 关联资源 ID
func relatedSourceIndexKey(relatedKey, relatedResourceId string) string {
	return relatedKey + "/" + relatedResourceId
}
