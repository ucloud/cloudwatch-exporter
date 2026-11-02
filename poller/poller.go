package poller

import (
	"context"
	"maps"
	"sort"
	"strings"
	"sync"
	"time"

	"go.uber.org/zap"

	"cloudwatch-exporter/client"
	"cloudwatch-exporter/config"
)

// Client 定义客户端接口（便于测试）
type Client interface {
	QueryInstant(ctx context.Context, productKey, projectId, region string, metricInfos []client.MetricReqInfo) (*client.QueryInstantResponse, error)
	GetProductMetrics(ctx context.Context, productKey, projectId string) ([]client.MetricDef, error)
	GetProductHighPrecisionMetrics(ctx context.Context, productKey, projectId string) ([]client.MetricDef, error)
	ListAllResources(ctx context.Context, productKey, projectId, region string) ([]client.ResourceItem, error)
	// ListMonitorProducts 获取 ProductKey -> ProductType 映射（关联资源的数字类型来源）
	ListMonitorProducts(ctx context.Context, projectId string) (map[string]int64, error)
	// ListRelatedResources 分页拉取关联资源并按源资源 ID 跨页合并（见 client.ListRelatedResources）
	ListRelatedResources(ctx context.Context, projectId, region string, resourceType, relatedResourceType int64, sourceResourceIds []string) (map[string][]string, error)
}

// relatedSourceLabel 关联资源指标上标注「它属于哪个源资源」的 label 名
const relatedSourceLabel = "source_resource_id"

// relatedSourceNameLabel 关联资源指标上标注「源资源叫什么名字」的 label 名。
// 资源名来自资源清单接口（ListResource 的 Name 字段）；拿不到时该 label 不出现。
const relatedSourceNameLabel = "source_resource_name"

// relatedTarget 由 [[scrape]].related_resources 派生出的关联资源采集目标。
// 同一个（关联产品, 项目, 地域）只生成一个目标，多个源产品关联到同一产品时合并到这里。
type relatedTarget struct {
	relatedProductKey string
	item              config.ScrapeItem   // 派生 item：ProductKey=关联产品，AllMetrics=true
	sources           []config.ScrapeItem // 所有把该产品列为关联资源的源 scrape item
}

// pollTarget 轮询目标：普通 scrape item，或关联资源派生 item
type pollTarget struct {
	item config.ScrapeItem
	// relatedSourceKey 非空表示这是关联资源采集，值为「关联产品/项目/地域」，
	// 用于取关系缓存、以及给样本注入 source_resource_id
	relatedSourceKey string
}

// frequencyGroup 按上报频率分组的指标集合
type frequencyGroup struct {
	intervalSec int      // 轮询间隔（秒），由 FrequencyMs 转换而来
	metrics     []string // 该组内的指标名称
}

// workItem 工作项（一批待查询的指标）
type workItem struct {
	scrapeItem  config.ScrapeItem
	projectId   string
	region      string
	metricInfos []client.MetricReqInfo
	intervalSec int    // 用于计算 staleAt
	relatedKey  string // 非空表示关联资源采集
}

// workResult 工作结果
type workResult struct {
	scrapeItem  config.ScrapeItem
	projectId   string
	region      string
	response    *client.QueryInstantResponse
	err         error
	intervalSec int    // 用于计算 staleAt
	relatedKey  string // 非空表示关联资源采集
}

// Poller 后台轮询器
type Poller struct {
	client          Client
	store           *Store
	scrapeItems     []config.ScrapeItem
	staleMultiplier int
	concurrency     int
	log             *zap.SugaredLogger
	wg              sync.WaitGroup
	stopCh          chan struct{}

	// 资源缓存同步间隔（秒）
	syncResourcesIntervalSec int

	// 四组缓存，各自内部加锁，实现见同名文件：
	//   products  产品元数据（ProductKey -> ProductType）
	//   metrics   指标定义（产品 -> 指标列表，含上报频率）
	//   resources 资源清单（all_resource_id 用）
	//   related   关联资源关系（正向列表 + 反向归属）
	products  *productCache
	metrics   *metricCache
	resources *resourceCache
	related   *relatedCache

	// configuredProductTypes 配置里的产品类型兜底（优先级：接口 > 配置 > 代码内置）
	configuredProductTypes map[string]int64

	// 关联资源目标（由 [[scrape]].related_resources 派生）
	relatedTargets []relatedTarget

	// 别名匹配情况：scrape 标识 -> 该 scrape 已出现过的 label 名（用于报告写错的别名源）
	aliasMu      sync.Mutex
	aliasReports map[string]*aliasReport

	// 已报过的「配置了但不存在」的资源 ID：scrape 标识 -> 缺失 ID 的签名。
	// 用于避免每轮同步都重复报同一份缺失清单。
	missingIdsMu       sync.Mutex
	reportedMissingIds map[string]string
}

// aliasReport 记录某个 scrape 已出现过的 label 名，用于在首轮采集后
// 报告匹配不到任何 label 的别名源（源名写错是静默失效的，不报出来用户无从发现）
type aliasReport struct {
	seen     map[string]struct{}
	reported bool
}

// aliasReportDelay 首轮采集后等待多久再检查别名匹配情况（留出各分组第一批响应到达的时间）
const aliasReportDelay = 30 * time.Second

// NewPoller 创建轮询器。
//
// productTypes 是配置文件里的产品类型兜底映射（product_key -> 数字类型），
// 可为 nil；解析优先级：接口 > 配置 > 代码内置。
func NewPoller(cli Client, store *Store, scrapeItems []config.ScrapeItem, staleMultiplier, concurrency, syncResourcesIntervalSec int, productTypes map[string]int64, log *zap.SugaredLogger) *Poller {
	p := &Poller{
		client:                   cli,
		store:                    store,
		scrapeItems:              scrapeItems,
		staleMultiplier:          staleMultiplier,
		concurrency:              concurrency,
		log:                      log,
		stopCh:                   make(chan struct{}),
		syncResourcesIntervalSec: syncResourcesIntervalSec,
		configuredProductTypes:   productTypes,
		aliasReports:             make(map[string]*aliasReport),
		reportedMissingIds:       make(map[string]string),
	}
	p.initCaches()
	return p
}

// initCaches 初始化四组缓存。NewPoller 与测试共用，避免构造点各自维护缓存字段。
func (p *Poller) initCaches() {
	p.products = newProductCache(p.client, p.log, p.configuredProductTypes)
	p.metrics = newMetricCache(p.client, p.log)
	p.resources = newResourceCache()
	p.related = newRelatedCache()
}

// Start 启动后台轮询（根据 GetProductMetrics 返回的上报频率分组轮询）
func (p *Poller) Start(ctx context.Context) {
	// 创建工作队列和结果收集通道
	workChan := make(chan workItem, 100)
	resultChan := make(chan workResult, 100)

	p.log.Debugf(" poller started with %d workers", p.concurrency)

	// 由 [[scrape]].related_resources 派生出关联资源采集目标
	p.relatedTargets = buildRelatedTargets(p.scrapeItems)
	p.warnRelatedOverlap()
	p.warnRelatedAliasConflicts()

	// 初始化同步资源缓存（all_resource_id=true 的 scrape item 需要）
	p.syncResources(ctx)

	// 启动消费者 workers（根据 concurrency 配置）
	for i := 0; i < p.concurrency; i++ {
		p.wg.Add(1)
		go p.worker(ctx, i, workChan, resultChan)
	}

	// 启动结果收集器
	p.wg.Add(1)
	go p.resultCollector(ctx, resultChan)

	// 为每个 scrape item 获取指标频率并启动分组轮询
	for _, item := range p.scrapeItems {
		p.startTargetLoops(ctx, pollTarget{item: item}, workChan)
	}

	// 关联资源目标：资源 ID 来自关系缓存，指标取关联产品的全部指标
	for _, rt := range p.relatedTargets {
		key := relatedSourceKey(rt.relatedProductKey, rt.item.ProjectId, rt.item.Region)
		p.startTargetLoops(ctx, pollTarget{item: rt.item, relatedSourceKey: key}, workChan)
	}

	// 启动定期清理过期样本（每分钟一次）
	p.wg.Add(1)
	go func() {
		defer p.wg.Done()
		ticker := time.NewTicker(60 * time.Second)
		defer ticker.Stop()
		for {
			select {
			case <-ticker.C:
				p.store.Prune()
			case <-p.stopCh:
				return
			case <-ctx.Done():
				return
			}
		}
	}()

	// 启动定期资源缓存同步
	p.wg.Add(1)
	go func() {
		defer p.wg.Done()
		ticker := time.NewTicker(time.Duration(p.syncResourcesIntervalSec) * time.Second)
		defer ticker.Stop()
		for {
			select {
			case <-ticker.C:
				p.syncResources(ctx)
			case <-p.stopCh:
				return
			case <-ctx.Done():
				return
			}
		}
	}()
}

// syncResources 同步资源缓存。
//
// 需要资源清单的有两类 scrape item：
//  1. all_resource_id=true：采集本身要用资源 ID 列表
//  2. 配了 related_resources：关联资源序列要标注源资源名（source_resource_name），
//     并且显式写的 resource_ids 需要校验合法性
//
// 两类都没有时不发任何请求，保持与不配关联资源时完全一致的行为。
func (p *Poller) syncResources(ctx context.Context) {
	// 收集需要同步的唯一 (productKey, projectId, region) 组合
	type syncKey struct {
		productKey string
		projectId  string
		region     string
	}
	seen := make(map[syncKey]bool)
	var toSync []syncKey

	for _, item := range p.scrapeItems {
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
		resources, err := p.client.ListAllResources(ctx, key.productKey, key.projectId, key.region)
		if err != nil {
			p.log.Errorf("failed to list resources for %s/%s/%s: %v", key.productKey, key.projectId, key.region, err)
			continue
		}

		// 更新缓存
		p.resources.replace(key.productKey, key.projectId, key.region, resources)

		p.log.Debugf("synced %d resources for product_key=%s, project=%s, region=%s",
			len(resources), key.productKey, key.projectId, key.region)
	}

	// 用刚同步的清单校验显式配置的 resource_ids
	p.checkConfiguredResourceIds()

	// 关联资源关系同步（依赖上面的资源缓存来解析 all_resource_id 的源资源）
	p.syncRelatedResources(ctx)
}

// needResourceList 判断某个 scrape item 是否需要拉取资源清单
func needResourceList(item config.ScrapeItem) bool {
	return item.AllResourceId || len(item.RelatedResources) > 0
}

// checkConfiguredResourceIds 校验显式配置的 resource_ids 是否真实存在。
//
// 配错的 ID 不会报错，只会静默查不到数据（表现为该资源没有序列），排查起来很费劲，
// 所以在同步资源清单时提前比对一遍，把不存在的 ID 直接报出来。
//
// 只在拿到该（产品, 项目, 地域）的资源清单时才比对；清单没同步成功时跳过，
// 避免把「接口失败」误报成「ID 非法」。
//
// 同一份缺失清单只报一次：sync_resources_interval_sec 默认 10 分钟一次，
// 每轮都报会刷屏。缺失集合发生变化时（新增了不存在的 ID、或资源被创建出来）会重新报。
func (p *Poller) checkConfiguredResourceIds() {
	for _, item := range p.scrapeItems {
		if len(item.ResourceIds) == 0 {
			continue
		}
		known, ok := p.resources.ids(item.ProductKey, item.ProjectId, item.Region)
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

		key := scrapeKey(item.ProductKey, item.ProjectId, item.Region)
		signature := strings.Join(missing, ",")
		p.missingIdsMu.Lock()
		if p.reportedMissingIds == nil {
			p.reportedMissingIds = make(map[string]string)
		}
		changed := p.reportedMissingIds[key] != signature
		if changed {
			p.reportedMissingIds[key] = signature
		}
		p.missingIdsMu.Unlock()
		if !changed {
			continue
		}

		p.log.Warnf("scrape %s (project=%s, region=%s): 配置的 resource_ids 里有 %d 个在资源清单中不存在，这些资源不会产生任何指标: %v",
			item.ProductKey, item.ProjectId, item.Region, len(missing), missing)
	}
}

// buildRelatedTargets 由 scrape item 的 related_resources 派生出关联资源采集目标。
// 按（关联产品, 项目, 地域）去重：多个源产品关联到同一产品时合并为一个目标。
func buildRelatedTargets(items []config.ScrapeItem) []relatedTarget {
	idx := make(map[string]int)
	var targets []relatedTarget

	for _, item := range items {
		for _, rp := range item.RelatedResources {
			key := relatedSourceKey(rp, item.ProjectId, item.Region)
			i, ok := idx[key]
			if !ok {
				targets = append(targets, relatedTarget{
					relatedProductKey: rp,
					item: config.ScrapeItem{
						ProductKey: rp,
						AllMetrics: true, // 关联资源取该产品全部指标
						ProjectId:  item.ProjectId,
						Region:     item.Region,
					},
				})
				i = len(targets) - 1
				idx[key] = i
			}
			// 关联资源沿用源 scrape 的 label_aliases：关联资源的样本也是这次采集的输出，
			// 客户改的别名（包括给 source_resource_id 改名）应当一致生效。
			// 多个源合并到同一目标时按键「先到先得」，冲突由 warnRelatedAliasConflicts 提示。
			targets[i].item.LabelAliases = mergeAliases(targets[i].item.LabelAliases, item.LabelAliases)
			targets[i].sources = append(targets[i].sources, item)
		}
	}
	return targets
}

// mergeAliases 合并别名映射：已存在的键保留先到的（配置顺序在前的源优先）
func mergeAliases(dst, src map[string]string) map[string]string {
	if len(src) == 0 {
		return dst
	}
	if dst == nil {
		dst = make(map[string]string, len(src))
	}
	for k, v := range src {
		if _, ok := dst[k]; !ok {
			dst[k] = v
		}
	}
	return dst
}

// warnRelatedOverlap 提示「同一产品既被普通采集又被当作关联资源采集」。
// 这种配置本身能跑，但同一资源会产生两组 label 不同的序列（关联采集的那组多一个
// source_resource_id），容易让人误以为指标重复，启动时提示一次。
func (p *Poller) warnRelatedOverlap() {
	if len(p.relatedTargets) == 0 {
		return
	}
	normal := make(map[string]struct{}, len(p.scrapeItems))
	for _, item := range p.scrapeItems {
		normal[scrapeKey(item.ProductKey, item.ProjectId, item.Region)] = struct{}{}
	}
	for _, t := range p.relatedTargets {
		key := scrapeKey(t.relatedProductKey, t.item.ProjectId, t.item.Region)
		if _, ok := normal[key]; ok {
			p.log.Warnf("related_resources: 关联产品 %s（project=%s, region=%s）已有独立的 [[scrape]] 配置，"+
				"同一资源会产生两组序列（关联采集的那组多一个 %s label），建议二选一",
				t.relatedProductKey, t.item.ProjectId, t.item.Region, relatedSourceLabel)
		}
	}
}

// warnRelatedAliasConflicts 提示「多个源把归属 label 改成了不同名字」。
// 合并后的目标只能有一个 label 名（按键先到先得，即配置顺序在前的源优先），
// 其余源的改名不会生效，这里在启动时说明清楚，避免静默失效。
func (p *Poller) warnRelatedAliasConflicts() {
	for _, label := range []string{relatedSourceLabel, relatedSourceNameLabel} {
		for _, t := range p.relatedTargets {
			firstName, firstSrc := "", ""
			for _, src := range t.sources {
				name, ok := src.LabelAliases[label]
				if !ok || name == "" {
					continue
				}
				if firstName == "" {
					firstName, firstSrc = name, src.ProductKey
					continue
				}
				if name != firstName {
					p.log.Warnf("related_resources: 关联产品 %s 的 %s 被 %s 改名为 %q、又被 %s 改名为 %q；"+
						"合并后的目标只能用一个名字，实际生效 %q（以配置顺序在前的源为准）",
						t.relatedProductKey, label, firstSrc, firstName, src.ProductKey, name, firstName)
				}
			}
		}
	}
}

// aliasedLabel 取 label 的别名；没配别名或别名为空时返回原名。
// 关联资源注入的 label（source_resource_id / source_resource_name）走这里改名，
// 与上游 TagMap 的 label 共用同一套 label_aliases 配置。
func aliasedLabel(item config.ScrapeItem, label string) string {
	if alias, ok := item.LabelAliases[label]; ok && alias != "" {
		return alias
	}
	return label
}

// relatedProjectIds 收集关联资源涉及的所有 projectId（去重并排序，保证调用顺序稳定）
func (p *Poller) relatedProjectIds() []string {
	seen := make(map[string]struct{})
	for _, t := range p.relatedTargets {
		if t.item.ProjectId != "" {
			seen[t.item.ProjectId] = struct{}{}
		}
		for _, src := range t.sources {
			if src.ProjectId != "" {
				seen[src.ProjectId] = struct{}{}
			}
		}
	}
	ids := make([]string, 0, len(seen))
	for id := range seen {
		ids = append(ids, id)
	}
	sort.Strings(ids)
	return ids
}

// sourceResourceIdsFor 取源资源 ID 列表。
// 显式配置 resource_ids 时直接用；all_resource_id 时用资源缓存。
// 返回 false 表示源资源列表尚未同步出来，调用方应跳过而不是退化成「查询全部」。
// 注意：返回空列表是合法结果（该源产品下确实没有资源），调用方不应把它当成「全部」。
func (p *Poller) sourceResourceIdsFor(src config.ScrapeItem) ([]string, bool) {
	if len(src.ResourceIds) > 0 {
		return src.ResourceIds, true
	}
	return p.resources.ids(src.ProductKey, src.ProjectId, src.Region)
}

// syncRelatedResources 同步关联资源关系缓存。
//
// 对每个关联目标：解析源/关联产品的数字类型，分页拉取关联资源（client 侧已按源资源
// 跨页合并），合并该目标下所有源产品的结果，最后整体替换缓存。
// 任一步失败则保留上一份缓存，避免把已有关联资源的序列清空。
func (p *Poller) syncRelatedResources(ctx context.Context) {
	if len(p.relatedTargets) == 0 {
		return
	}

	// 先刷新产品元数据：关联资源接口要数字类型，而源产品可能本身没有指标，
	// 只能从产品列表拿 ProductKey -> ProductType
	p.products.refresh(ctx, p.relatedProjectIds())

	for _, t := range p.relatedTargets {
		key := relatedSourceKey(t.relatedProductKey, t.item.ProjectId, t.item.Region)

		relatedType, err := p.products.typeFor(ctx, t.relatedProductKey, t.item.ProjectId)
		if err != nil {
			p.log.Errorf(" related resources: %v (target=%s/%s/%s), keep previous cache",
				err, t.relatedProductKey, t.item.ProjectId, t.item.Region)
			continue
		}

		union := make(map[string]struct{})
		reverse := make(map[string]string) // 关联资源 ID -> 源资源 ID
		failed := false

		for _, src := range t.sources {
			srcType, err := p.products.typeFor(ctx, src.ProductKey, src.ProjectId)
			if err != nil {
				p.log.Errorf(" related resources: %v (source=%s), keep previous cache", err, src.ProductKey)
				failed = true
				break
			}
			sourceIds, ok := p.sourceResourceIdsFor(src)
			if !ok {
				p.log.Warnf(" related resources: 源资源列表尚未就绪，跳过本轮: source=%s/%s/%s",
					src.ProductKey, src.ProjectId, src.Region)
				failed = true
				break
			}
			if len(sourceIds) == 0 {
				// 该源产品下确实没有资源：不要调用接口（不传 ResourceIds 会被上游当成「全部」）
				p.log.Debugf(" related resources: 源产品 %s 下无资源，跳过: project=%s, region=%s",
					src.ProductKey, src.ProjectId, src.Region)
				continue
			}

			merged, err := p.client.ListRelatedResources(ctx, src.ProjectId, src.Region,
				srcType, relatedType, sourceIds)
			if err != nil {
				p.log.Errorf(" related resources: list failed (source=%s, related=%s): %v, keep previous cache",
					src.ProductKey, t.relatedProductKey, err)
				failed = true
				break
			}

			srcIds := make([]string, 0, len(merged))
			for sid := range merged {
				srcIds = append(srcIds, sid)
			}
			sort.Strings(srcIds)

			for _, sid := range srcIds {
				for _, rid := range merged[sid] {
					union[rid] = struct{}{}
					if _, exists := reverse[rid]; !exists {
						reverse[rid] = sid
					}
				}
			}
		}

		if failed {
			continue
		}

		ids := make([]string, 0, len(union))
		for id := range union {
			ids = append(ids, id)
		}
		sort.Strings(ids)

		p.related.replace(key, ids, reverse)

		p.log.Debugf(" synced %d related resources for %s (sources=%d, project=%s, region=%s)",
			len(ids), t.relatedProductKey, len(t.sources), t.item.ProjectId, t.item.Region)
	}
}

// startTargetLoops 解析指标频率并为每个频率组启动一个轮询循环
func (p *Poller) startTargetLoops(ctx context.Context, target pollTarget, workChan chan<- workItem) {
	groups := p.resolveFrequencyGroups(ctx, target.item)
	for _, group := range groups {
		group := group
		p.wg.Add(1)
		go func() {
			defer p.wg.Done()
			p.pollLoop(ctx, target, group, workChan)
		}()
	}
}

// resolveFrequencyGroups 获取指标上报频率并分组
func (p *Poller) resolveFrequencyGroups(ctx context.Context, item config.ScrapeItem) []frequencyGroup {
	// 1. 取指标定义（普通 + 高精度合并，走指标缓存）
	metricDefs, err := p.metrics.get(ctx, item.ProductKey, item.ProjectId)
	if err != nil {
		p.log.Errorf(" fetch metrics for %s failed: %v, fallback to 60s default", item.ProductKey, err)
		return p.fallbackFrequencyGroups(item)
	}

	// 2. 如果非 all_metrics 模式，只保留用户指定的指标
	if !item.AllMetrics {
		want := make(map[string]struct{}, len(item.Metrics))
		for _, m := range item.Metrics {
			want[m] = struct{}{}
		}
		filtered := make([]client.MetricDef, 0, len(item.Metrics))
		for _, def := range metricDefs {
			if _, ok := want[def.Metric]; ok {
				filtered = append(filtered, def)
			}
		}
		metricDefs = filtered
	}

	if len(metricDefs) == 0 {
		p.log.Warnf(" no metrics resolved for %s", item.ProductKey)
		return nil
	}

	// 3. 按 FrequencyMs 分组
	groupMap := make(map[int32][]string)
	for _, def := range metricDefs {
		groupMap[def.FrequencyMs] = append(groupMap[def.FrequencyMs], def.Metric)
	}

	groups := make([]frequencyGroup, 0, len(groupMap))
	for freqMs, metrics := range groupMap {
		intervalSec := frequencyMsToInterval(freqMs)
		groups = append(groups, frequencyGroup{
			intervalSec: intervalSec,
			metrics:     metrics,
		})
	}

	return groups
}

// fallbackFrequencyGroups API 调用失败时的降级方案：使用配置中的 metrics，默认 60s 间隔
func (p *Poller) fallbackFrequencyGroups(item config.ScrapeItem) []frequencyGroup {
	if len(item.Metrics) == 0 {
		return nil
	}
	return []frequencyGroup{
		{intervalSec: 60, metrics: item.Metrics},
	}
}

// frequencyMsToInterval 将上报频率（毫秒）转为轮询间隔（秒），最小 1s，默认 60s
func frequencyMsToInterval(freqMs int32) int {
	if freqMs <= 0 {
		return 60
	}
	sec := int(freqMs) / 1000
	if sec < 1 {
		sec = 1
	}
	return sec
}

// Stop 停止所有轮询
func (p *Poller) Stop() {
	close(p.stopCh)
	p.wg.Wait()
}

// pollLoop 单个频率组的轮询循环
func (p *Poller) pollLoop(ctx context.Context, target pollTarget, group frequencyGroup, workChan chan<- workItem) {
	ticker := time.NewTicker(time.Duration(group.intervalSec) * time.Second)
	defer ticker.Stop()

	// 构建本组的 scrapeItem（使用分组内的指标列表，不修改原始参数）
	groupTarget := target
	groupTarget.item.Metrics = group.metrics
	groupTarget.item.AllMetrics = false

	// 启动后立即执行第一次
	p.pollOnce(ctx, groupTarget, group.intervalSec, workChan)

	for {
		select {
		case <-ticker.C:
			p.pollOnce(ctx, groupTarget, group.intervalSec, workChan)
		case <-p.stopCh:
			return
		case <-ctx.Done():
			return
		}
	}
}

// pollOnce 单次轮询 - 生产者模式：生成工作项并推送到队列
func (p *Poller) pollOnce(ctx context.Context, target pollTarget, intervalSec int, workChan chan<- workItem) {
	item := target.item
	// 使用 scrape 级别的 project_id 和 region
	projectId := item.ProjectId
	region := item.Region

	if target.relatedSourceKey != "" {
		// 关联资源目标：资源 ID 来自关系缓存
		item.ResourceIds = p.related.ids(target.relatedSourceKey)
		if len(item.ResourceIds) == 0 {
			p.log.Warnf("no cached related resources for %s, skipping poll", item.ProductKey)
			return
		}
	} else if item.AllResourceId {
		// all_resource_id=true 时从缓存获取资源 ID 列表；
		// 缓存还没同步出来（或为空）时保留配置里显式写的 resource_ids
		if cached, ok := p.resources.ids(item.ProductKey, item.ProjectId, item.Region); ok && len(cached) > 0 {
			item.ResourceIds = cached
		}
		if len(item.ResourceIds) == 0 {
			p.log.Warnf("no cached resources for %s, skipping poll", item.ProductKey)
			return
		}
	}

	// 展开 metricInfos（笛卡尔积：resource × metric × tags）
	metricInfos := expandMetricInfos(item)
	totalMetricInfos := len(metricInfos)

	// 按批次（每批10个）切分并推送到工作队列
	const batchSize = 10
	batchCount := 0
	for i := 0; i < len(metricInfos); i += batchSize {
		end := i + batchSize
		if end > len(metricInfos) {
			end = len(metricInfos)
		}

		work := workItem{
			scrapeItem:  item,
			projectId:   projectId,
			region:      region,
			metricInfos: metricInfos[i:end],
			intervalSec: intervalSec,
			relatedKey:  target.relatedSourceKey,
		}

		select {
		case workChan <- work:
			batchCount++
		case <-ctx.Done():
			return
		case <-p.stopCh:
			return
		}
	}

	p.log.Debugf(" dispatched %s: %d series in %d batches (interval=%ds)", item.ProductKey, totalMetricInfos, batchCount, intervalSec)
}

// worker 消费者：从队列中获取工作项并调用 QueryInstant
func (p *Poller) worker(ctx context.Context, id int, workChan <-chan workItem, resultChan chan<- workResult) {
	defer p.wg.Done()
	p.log.Debugf(" worker %d started", id)

	for {
		select {
		case <-ctx.Done():
			return
		case work, ok := <-workChan:
			if !ok {
				return
			}

			// 调用 QueryInstant
			resp, err := p.client.QueryInstant(ctx, work.scrapeItem.ProductKey, work.projectId, work.region, work.metricInfos)

			// 推送结果到结果通道
			result := workResult{
				scrapeItem:  work.scrapeItem,
				projectId:   work.projectId,
				region:      work.region,
				response:    resp,
				err:         err,
				intervalSec: work.intervalSec,
				relatedKey:  work.relatedKey,
			}

			select {
			case resultChan <- result:
			case <-ctx.Done():
				return
			}
		}
	}
}

// resultCollector 结果收集器：处理查询结果并存储
func (p *Poller) resultCollector(ctx context.Context, resultChan <-chan workResult) {
	defer p.wg.Done()
	p.log.Infof(" result collector started")

	for {
		select {
		case <-ctx.Done():
			p.log.Infof(" result collector stopped")
			return
		case result, ok := <-resultChan:
			if !ok {
				p.log.Infof(" result collector: result channel closed")
				return
			}

			if result.err != nil {
				p.log.Errorf(" poll %s failed: %v", result.scrapeItem.ProductKey, result.err)
				continue
			}

			// 转换为 Sample 并写入 store
			samples := p.convertToSamples(pollTarget{item: result.scrapeItem, relatedSourceKey: result.relatedKey},
				result.projectId, result.region, result.intervalSec, result.response)
			p.store.PutBatch(samples)
		}
	}
}

// rawLabels 构建别名生效前的 label 集合：内置 label + 上游 TagMap 原样 key
func rawLabels(sample Sample, tagMap map[string]string) map[string]string {
	raw := make(map[string]string, len(tagMap)+6)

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
	// 上游 TagMap 的 key 原样使用，与内置 label 同名时以 TagMap 为准（保持既有语义）
	maps.Copy(raw, tagMap)

	return raw
}

// buildLabels 构建样本的最终 label 集合：内置 label + 上游 TagMap，再应用别名映射。
// label 名原样透传、不做大小写转换；需要归一化时由别名配置承担。
// 结果在写入 store 时定稿，使 store 的序列身份与对外暴露的身份保持一致。
func buildLabels(sample Sample, tagMap, aliases map[string]string) map[string]string {
	raw := rawLabels(sample, tagMap)

	if len(aliases) == 0 {
		return raw
	}

	// 按名排序遍历，保证别名撞名时结果确定（不随 map 遍历顺序变化）
	names := make([]string, 0, len(raw))
	for name := range raw {
		names = append(names, name)
	}
	sort.Strings(names)

	labels := make(map[string]string, len(raw))
	for _, name := range names {
		if alias, ok := aliases[name]; ok {
			// 别名目标与其它 label 撞名时，排序靠后的源名胜出，结果确定
			labels[alias] = raw[name]
			continue
		}
		labels[name] = raw[name]
	}
	return labels
}

// scrapeKey 标识一个 scrape 目标（同一目标下各分组的可用 label 名相同）
func scrapeKey(productKey, projectId, region string) string {
	return productKey + "/" + projectId + "/" + region
}

// noteLabels 累积某个 scrape 出现过的 label 名；第一次累积时安排一次别名匹配检查。
// 延迟到首轮采集之后再查，避免各分组响应到达先后造成的误报。
func (p *Poller) noteLabels(key string, names map[string]struct{}) {
	p.aliasMu.Lock()
	defer p.aliasMu.Unlock()

	if p.aliasReports == nil {
		p.aliasReports = make(map[string]*aliasReport)
	}
	rep := p.aliasReports[key]
	if rep == nil {
		rep = &aliasReport{seen: make(map[string]struct{}, len(names))}
		p.aliasReports[key] = rep
		time.AfterFunc(aliasReportDelay, func() { p.reportUnmatchedAliases(key) })
	}
	for name := range names {
		rep.seen[name] = struct{}{}
	}
}

// reportUnmatchedAliases 报告匹配不到任何 label 的别名源，并列出实际可用的 label 名。
// 源名写错时别名会静默失效，这个告警是用户发现写错的唯一途径（尤其是上游 key 含
// `.`、`-` 等字符时，`/metrics` 上显示的是转义后的名字，照着抄会抄错）。
// 每个 scrape 只报告一次。
func (p *Poller) reportUnmatchedAliases(key string) {
	p.aliasMu.Lock()
	rep := p.aliasReports[key]
	if rep == nil || rep.reported {
		p.aliasMu.Unlock()
		return
	}
	rep.reported = true
	available := make([]string, 0, len(rep.seen))
	matched := make(map[string]struct{}, len(rep.seen))
	for name := range rep.seen {
		available = append(available, name)
		matched[name] = struct{}{}
	}
	p.aliasMu.Unlock()
	sort.Strings(available)

	for _, item := range p.scrapeItems {
		if scrapeKey(item.ProductKey, item.ProjectId, item.Region) != key {
			continue
		}
		for src := range item.LabelAliases {
			if _, ok := matched[src]; ok {
				continue
			}
			p.log.Warnf("label_aliases 源名 %q 未匹配到任何 label，该别名不会生效；本次采集到的 label 名: %v", src, available)
		}
	}
}

// convertToSamples 将上游响应转为 Sample 列表
func (p *Poller) convertToSamples(target pollTarget, projectId, region string, intervalSec int, resp *client.QueryInstantResponse) []Sample {
	item := target.item
	now := time.Now().Unix()
	staleAt := now + int64(intervalSec*p.staleMultiplier)

	var samples []Sample
	// 收集本次响应出现过的 label 名，供别名匹配检查（内置 label 名固定）
	seenNames := make(map[string]struct{}, len(config.BuiltinLabelNames))
	for _, name := range config.BuiltinLabelNames {
		seenNames[name] = struct{}{}
	}
	for _, metricInfo := range resp.Data.List {
		if metricInfo.ErrCode != 0 {
			p.log.Warnf(" metric %s query error: code=%d, msg=%s", metricInfo.Metric, metricInfo.ErrCode, metricInfo.ErrMsg)
			continue
		}
		for _, result := range metricInfo.Results {
			sample := Sample{
				ProductKey:     item.ProductKey,
				Metric:         metricInfo.Metric,
				ResourceId:     metricInfo.ResourceId,
				ResourceName:   metricInfo.ResourceName,
				ResourceRemark: metricInfo.ResourceRemark,
				Region:         region,
				ProjectId:      projectId,
				Value:          result.Value,
				Timestamp:      result.Timestamp,
				StaleAt:        staleAt,
			}
			sample.Labels = buildLabels(sample, result.TagMap, item.LabelAliases)
			if target.relatedSourceKey != "" {
				// 关联资源指标：标注它属于哪个源资源（如 eip 属于哪个 ulb）。
				// 查不到归属时不写这个 label，而不是写空串：Prometheus 里 label="" 等价于
				// 没有该 label，写空串会让「普通采集」和「关联采集」对同一资源产生两条
				// 内部键不同、对外身份相同的序列，最终变成重复样本。
				if src := p.related.sourceOf(target.relatedSourceKey, metricInfo.ResourceId); src != "" {
					// 这个 label 是在 buildLabels 之后注入的，别名不会自动作用到它，
					// 所以这里手动查一次 label_aliases，让它和上游 TagMap 的 label 一样可改名。
					sample.Labels[aliasedLabel(item, relatedSourceLabel)] = src
					// 记「源名」而不是改名后的名字：别名诊断比对的就是源名，
					// 记源名才能让 reportUnmatchedAliases 正确判定该别名已生效。
					seenNames[relatedSourceLabel] = struct{}{}

					// 源资源名：来自资源清单缓存。只有源 scrape 配了 all_resource_id=true
					// 才会同步资源清单，才拿得到名字；拿不到就不写这个 label（而不是写空串，
					// 理由同上面 source_resource_id 的注释）。
					if srcName, ok := p.resources.name(src); ok {
						sample.Labels[aliasedLabel(item, relatedSourceNameLabel)] = srcName
					}
					seenNames[relatedSourceNameLabel] = struct{}{}
				}
			} else if len(item.RelatedResources) > 0 {
				// 本 scrape 派生出的关联资源会带上归属 label（名字可能被别名改掉），
				// 先登记源名，避免别名诊断误报「source_resource_id 未匹配到任何 label」
				seenNames[relatedSourceLabel] = struct{}{}
				seenNames[relatedSourceNameLabel] = struct{}{}
			}
			for name := range result.TagMap {
				seenNames[name] = struct{}{}
			}
			samples = append(samples, sample)
		}
	}
	// 关联资源目标用独立的 key 记录 label 名：否则会和「同产品同项目地域的普通采集」
	// 撞在同一个 key 上，把两边的 label 名混在一起，影响原有别名诊断
	reportKey := scrapeKey(item.ProductKey, projectId, region)
	if target.relatedSourceKey != "" {
		reportKey = "related:" + reportKey
	}
	p.noteLabels(reportKey, seenNames)
	return samples
}

// expandMetricInfos 将 ScrapeItem 展开为 MetricReqInfo 列表（resource × metric 笛卡尔积）
func expandMetricInfos(item config.ScrapeItem) []client.MetricReqInfo {
	var infos []client.MetricReqInfo

	// 转换 tags map[string][]string -> []MetricReqTag（排序 key 确保顺序确定）
	tagKeys := make([]string, 0, len(item.Tags))
	for k := range item.Tags {
		tagKeys = append(tagKeys, k)
	}
	sort.Strings(tagKeys)
	var tagList []client.MetricReqTag
	for _, key := range tagKeys {
		tagList = append(tagList, client.MetricReqTag{
			TagKey:    key,
			TagValues: item.Tags[key],
		})
	}

	// 确定 TagOperation：多 tag 时默认 "and"
	tagOperation := ""
	if len(tagList) > 1 {
		tagOperation = "and"
	}

	// 笛卡尔积：resource × metric
	for _, resourceId := range item.ResourceIds {
		for _, metric := range item.Metrics {
			infos = append(infos, client.MetricReqInfo{
				Metric:       metric,
				ResourceId:   resourceId,
				TagList:      tagList,
				TagOperation: tagOperation,
			})
		}
	}

	return infos
}
