package poller

import (
	"sync"
	"time"
)

// Sample 单个样本点（productKey+metric+resourceId+tags 组合唯一标识一个时间序列）
type Sample struct {
	ProductKey   string
	Metric       string
	ResourceId   string
	ResourceName string
	Region       string
	ProjectId    string
	TagMap       map[string]string
	Labels       map[string]string // scrape 配置的自定义静态标签
	Value        float64
	Timestamp    int64
	StaleAt      int64 // 超过此时间戳视为过期
}

// Store 内存缓存（线程安全）
type Store struct {
	mu      sync.RWMutex
	samples map[string]Sample // key: seriesKey (productKey/metric/resourceId/tags_hash)
}

// NewStore 创建存储
func NewStore() *Store {
	return &Store{
		samples: make(map[string]Sample),
	}
}

// Put 更新单个样本
func (s *Store) Put(sample Sample) {
	s.mu.Lock()
	defer s.mu.Unlock()
	key := seriesKey(sample.ProductKey, sample.Metric, sample.ResourceId, sample.TagMap)
	s.samples[key] = sample
}

// PutBatch 批量更新
func (s *Store) PutBatch(samples []Sample) {
	s.mu.Lock()
	defer s.mu.Unlock()
	for _, sample := range samples {
		key := seriesKey(sample.ProductKey, sample.Metric, sample.ResourceId, sample.TagMap)
		s.samples[key] = sample
	}
}

// GetAll 返回当前所有未过期的样本
func (s *Store) GetAll() []Sample {
	s.mu.RLock()
	defer s.mu.RUnlock()

	now := time.Now().Unix()
	result := make([]Sample, 0, len(s.samples))
	for _, sample := range s.samples {
		if sample.StaleAt >= now {
			result = append(result, sample)
		}
	}
	return result
}

// Prune 清理过期样本（定期调用）
func (s *Store) Prune() {
	s.mu.Lock()
	defer s.mu.Unlock()

	now := time.Now().Unix()
	for key, sample := range s.samples {
		if sample.StaleAt < now {
			delete(s.samples, key)
		}
	}
}

// seriesKey 生成唯一键（productKey/metric/resourceId/tag1=v1,tag2=v2）
func seriesKey(productKey, metric, resourceId string, tagMap map[string]string) string {
	key := productKey + "/" + metric + "/" + resourceId
	if len(tagMap) > 0 {
		key += "/"
		for k, v := range tagMap {
			key += k + "=" + v + ","
		}
	}
	return key
}
