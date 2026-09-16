package poller

import (
	"sort"
	"strconv"
	"strings"
	"sync"
	"time"
)

// Sample 单个样本点（metric + 全部 label 名值对 唯一标识一个时间序列）
type Sample struct {
	ProductKey     string
	Metric         string
	ResourceId     string
	ResourceName   string
	ResourceRemark string
	Region         string
	ProjectId      string
	// Labels 最终 label 名 -> 值（内置 label + 上游 TagMap，别名已应用），写入时定稿
	Labels    map[string]string
	Value     float64
	Timestamp int64
	StaleAt   int64 // 超过此时间戳视为过期
}

// Store 内存缓存（线程安全）
type Store struct {
	mu      sync.RWMutex
	samples map[string]Sample // key: seriesKey（指标名 + 全部 label 名值对）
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
	key := seriesKey(sample.Metric, sample.Labels)
	s.samples[key] = sample
}

// PutBatch 批量更新
func (s *Store) PutBatch(samples []Sample) {
	s.mu.Lock()
	defer s.mu.Unlock()
	for _, sample := range samples {
		key := seriesKey(sample.Metric, sample.Labels)
		s.samples[key] = sample
	}
}

// GetAll 返回当前所有样本（过期清理由 Prune 负责，此处不做过滤）
func (s *Store) GetAll() []Sample {
	s.mu.RLock()
	defer s.mu.RUnlock()

	result := make([]Sample, 0, len(s.samples))
	for _, sample := range s.samples {
		result = append(result, sample)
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

// seriesKey 生成唯一键：指标名 + 全部 label 名值对。
// 该键与对外暴露的序列身份（Prometheus 的 指标名 + label 名 + label 值）完全一致，
// 因此「对外相同」必然「内部相同」，「对外不同」必然「内部不同」。
func seriesKey(metric string, labels map[string]string) string {
	keys := make([]string, 0, len(labels))
	for k := range labels {
		keys = append(keys, k)
	}
	sort.Strings(keys)

	// 用长度前缀而非分隔符拼接：label 值可能包含任意字符（如 resource_remark 是自由文本），
	// 固定分隔符会让不同的 label 集合拼出同一个键。
	var b strings.Builder
	writePart := func(s string) {
		b.WriteString(strconv.Itoa(len(s)))
		b.WriteByte(':')
		b.WriteString(s)
	}
	writePart(metric)
	for _, k := range keys {
		writePart(k)
		writePart(labels[k])
	}
	return b.String()
}
