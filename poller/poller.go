package poller

import (
	"context"
	"log"
	"sync"
	"time"

	"ucloud-exporter/client"
	"ucloud-exporter/config"
)

// Client 定义客户端接口（便于测试）
type Client interface {
	QueryInstant(ctx context.Context, productKey, projectId, region string, metricInfos []client.MetricReqInfo) (*client.QueryInstantResponse, error)
}

// Poller 后台轮询器
type Poller struct {
	client          Client
	store           *Store
	scrapeItems     []config.ScrapeItem
	globalProjectId string
	globalRegion    string
	staleMultiplier int
	wg              sync.WaitGroup
	stopCh          chan struct{}
}

// NewPoller 创建轮询器
func NewPoller(cli Client, store *Store, scrapeItems []config.ScrapeItem, globalProjectId, globalRegion string, staleMultiplier int) *Poller {
	return &Poller{
		client:          cli,
		store:           store,
		scrapeItems:     scrapeItems,
		globalProjectId: globalProjectId,
		globalRegion:    globalRegion,
		staleMultiplier: staleMultiplier,
		stopCh:          make(chan struct{}),
	}
}

// Start 启动后台轮询（按每个 scrape item 的 poll_interval_sec 分别调度）
func (p *Poller) Start(ctx context.Context) {
	for _, item := range p.scrapeItems {
		item := item
		p.wg.Add(1)
		go func() {
			defer p.wg.Done()
			p.pollLoop(ctx, item)
		}()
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
}

// Stop 停止所有轮询
func (p *Poller) Stop() {
	close(p.stopCh)
	p.wg.Wait()
}

// pollLoop 单个 scrape item 的轮询循环
func (p *Poller) pollLoop(ctx context.Context, item config.ScrapeItem) {
	ticker := time.NewTicker(time.Duration(item.PollIntervalSec) * time.Second)
	defer ticker.Stop()

	// 启动后立即执行第一次
	p.pollOnce(ctx, item)

	for {
		select {
		case <-ticker.C:
			p.pollOnce(ctx, item)
		case <-p.stopCh:
			return
		case <-ctx.Done():
			return
		}
	}
}

// pollOnce 单次轮询
func (p *Poller) pollOnce(ctx context.Context, item config.ScrapeItem) {
	// 展开 metricInfos（笛卡尔积：resource × metric × tags）
	metricInfos := expandMetricInfos(item)

	// 获取 project_id 和 region（scrape 配置优先，否则使用全局）
	projectId := item.GetProjectId(p.globalProjectId)
	region := item.GetRegion(p.globalRegion)

	resp, err := p.client.QueryInstant(ctx, item.ProductKey, projectId, region, metricInfos)
	if err != nil {
		log.Printf("[ERROR] poll %s failed: %v", item.ProductKey, err)
		return
	}

	// 转换为 Sample 并写入 store
	samples := p.convertToSamples(item, projectId, region, resp)
	p.store.PutBatch(samples)

	log.Printf("[INFO] polled %s: %d metrics, %d samples", item.ProductKey, len(resp.Data.List), len(samples))
}

// convertToSamples 将上游响应转为 Sample 列表
func (p *Poller) convertToSamples(item config.ScrapeItem, projectId, region string, resp *client.QueryInstantResponse) []Sample {
	now := time.Now().Unix()
	staleAt := now + int64(item.PollIntervalSec*p.staleMultiplier)

	var samples []Sample
	for _, metricInfo := range resp.Data.List {
		for _, result := range metricInfo.Results {
			for _, point := range result.Values {
				samples = append(samples, Sample{
					ProductKey:   item.ProductKey,
					Metric:       metricInfo.Metric,
					ResourceId:   result.ResourceId,
					ResourceName: result.ResourceName,
					Region:       region,
					ProjectId:    projectId,
					TagMap:       result.TagMap,
					Labels:       item.Labels,
					Value:        point.Value,
					Timestamp:    point.Timestamp,
					StaleAt:      staleAt,
				})
			}
		}
	}
	return samples
}

// expandMetricInfos 将 ScrapeItem 展开为 MetricReqInfo 列表（resource × metric × tags 笛卡尔积）
func expandMetricInfos(item config.ScrapeItem) []client.MetricReqInfo {
	var infos []client.MetricReqInfo

	// 转换 tags map[string][]string -> []MetricTagKV
	var tagList []client.MetricTagKV
	for key, values := range item.Tags {
		tagList = append(tagList, client.MetricTagKV{
			Key:    key,
			Values: values,
		})
	}

	// 笛卡尔积
	for _, resourceId := range item.ResourceIds {
		for _, metric := range item.Metrics {
			infos = append(infos, client.MetricReqInfo{
				Metric:     metric,
				ResourceId: resourceId,
				TagList:    tagList,
			})
		}
	}

	return infos
}
