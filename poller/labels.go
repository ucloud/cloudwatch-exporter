package poller

import (
	"maps"
	"sort"
	"strings"
	"sync"
	"time"

	"go.uber.org/zap"

	"cloudwatch-exporter/cache"
	"cloudwatch-exporter/config"
)

// aliasReport 记录某个采集项已出现过的 label 名
type aliasReport struct {
	seen     map[string]struct{}
	reported bool
}

// aliasReportDelay 首轮采集后等待多久再检查别名匹配情况
const aliasReportDelay = 30 * time.Second

// labeler 构造最终 label 集合，并做别名匹配诊断
type labeler struct {
	meta Metadata
	cfg  *config.Config
	log  *zap.SugaredLogger

	mu      sync.Mutex
	reports map[string]*aliasReport
}

func newLabeler(meta Metadata, cfg *config.Config, log *zap.SugaredLogger) *labeler {
	return &labeler{
		meta:    meta,
		cfg:     cfg,
		log:     log,
		reports: make(map[string]*aliasReport),
	}
}

// build 构造一条样本的最终 label 集合：内置 label + 上游 TagMap + 关联资源归属，最后应用别名表。
// seen 累积本次响应出现过的 label 名。
func (l *labeler) build(target cache.Target, sample Sample, tagMap map[string]string, seen map[string]struct{}) map[string]string {
	item := target.Item
	raw := rawLabels(sample, tagMap)

	// 关联资源指标：标注它属于哪个源资源；查不到归属时不写这个 label
	if src := l.meta.SourceResourceOf(target.Key, sample.ResourceId); src != "" {
		raw[config.DerivedSourceResourceIDLabel] = src
		if srcName, ok := l.meta.ResourceName(src); ok {
			raw[config.DerivedSourceResourceNameLabel] = srcName
		}
		seen[config.DerivedSourceResourceIDLabel] = struct{}{}
		seen[config.DerivedSourceResourceNameLabel] = struct{}{}
	}
	// 源采集项配了 related_resources 时，这两个 label 会出现在派生目标的序列上，
	// 先登记，供别名诊断（reportUnmatched）使用
	if len(item.RelatedResources) > 0 {
		seen[config.DerivedSourceResourceIDLabel] = struct{}{}
		seen[config.DerivedSourceResourceNameLabel] = struct{}{}
	}

	return buildLabels(raw, item.LabelAliases)
}

// recordLabelNames 累积某个采集项出现过的 label 名；第一次累积时安排一次别名匹配检查
func (l *labeler) recordLabelNames(key string, names map[string]struct{}) {
	l.mu.Lock()
	defer l.mu.Unlock()

	report := l.reports[key]
	if report == nil {
		report = &aliasReport{seen: make(map[string]struct{}, len(names))}
		l.reports[key] = report
		time.AfterFunc(aliasReportDelay, func() { l.reportUnmatched(key) })
	}
	for name := range names {
		report.seen[name] = struct{}{}
	}
}

// reportUnmatched 报告匹配不到任何 label 的别名源，并列出实际可用的 label 名
// （每个采集项只报告一次）。
func (l *labeler) reportUnmatched(key string) {
	l.mu.Lock()
	defer l.mu.Unlock()

	report := l.reports[key]
	if report == nil || report.reported {
		return
	}
	report.reported = true

	// 派生目标的 label 名登记在「源键/关联产品」下，检查源采集项的别名时一并算上
	seen := make(map[string]struct{}, len(report.seen))
	for name := range report.seen {
		seen[name] = struct{}{}
	}
	prefix := key + "/"
	for reportKey, derived := range l.reports {
		if !strings.HasPrefix(reportKey, prefix) {
			continue
		}
		for name := range derived.seen {
			seen[name] = struct{}{}
		}
	}

	available := make([]string, 0, len(seen))
	for name := range seen {
		available = append(available, name)
	}
	sort.Strings(available)

	for _, item := range l.cfg.Scrape {
		if config.ScrapeKey(item.ProductKey, item.ProjectId, item.Region) != key {
			continue
		}
		for aliasSource := range item.LabelAliases {
			if _, ok := seen[aliasSource]; ok {
				continue
			}
			l.log.Warnf("label_aliases 源名 %q 未匹配到任何 label，该别名不会生效；本次采集到的 label 名: %v", aliasSource, available)
		}
	}
}

// newLabelNameSet 本次响应出现过的 label 名（内置 label 名固定）
func newLabelNameSet() map[string]struct{} {
	seen := make(map[string]struct{}, len(config.BuiltinLabelNames))
	for _, name := range config.BuiltinLabelNames {
		seen[name] = struct{}{}
	}
	return seen
}

// rawLabels 构建别名生效前的 label 集合：内置 label + 上游 TagMap 原样 key
func rawLabels(sample Sample, tagMap map[string]string) map[string]string {
	raw := make(map[string]string, len(tagMap)+len(config.BuiltinLabelNames))

	raw["product_key"] = sample.ProductKey
	raw["resource_id"] = sample.ResourceId
	raw["region"] = sample.Region
	raw["project_id"] = sample.ProjectId
	if sample.ResourceName != "" {
		raw["resource_name"] = sample.ResourceName
	}
	if sample.ResourceRemark != "" {
		raw["resource_remark"] = sample.ResourceRemark
	}
	// 上游 TagMap 的 key 原样使用，与内置 label 同名时以 TagMap 为准
	maps.Copy(raw, tagMap)

	return raw
}

// buildLabels 应用别名映射，返回最终的 label 集合（label 名原样透传，不做大小写转换）
func buildLabels(raw, aliases map[string]string) map[string]string {
	if len(aliases) == 0 {
		return raw
	}

	names := make([]string, 0, len(raw))
	for name := range raw {
		names = append(names, name)
	}
	sort.Strings(names)

	labels := make(map[string]string, len(raw))
	for _, name := range names {
		if alias, ok := aliases[name]; ok {
			// 别名目标与其它 label 撞名时，排序靠后的源名胜出
			labels[alias] = raw[name]
			continue
		}
		labels[name] = raw[name]
	}
	return labels
}
