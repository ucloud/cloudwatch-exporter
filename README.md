# ucloud-exporter

标准 Prometheus Exporter，用于采集 UCloud 云产品监控数据并暴露为 Prometheus 指标。

## 特性

- **后台轮询 + 内存缓存**：独立于 Prometheus 抓取周期，按配置的 `poll_interval_sec` 后台定时查询上游 API，将最新样本缓存在内存；Prometheus 抓取时立即返回
- **瞬时值查询**：调用上游 `QueryMetricDataSetInstant` Action 获取当前时刻指标值
- **自动分批**：单次请求 `MetricInfos` 数量超过 `req_batch_max` 时自动切分并发调用
- **过期策略**：样本超过 `interval * stale_multiplier` 未刷新时停止暴露
- **多产品支持**：通过 `[[scrape]]` 配置多个产品（cvm、rds、redis 等）
- **灵活轮询间隔**：全局默认 60s（对齐云监控标准粒度），单条目可覆盖为更短间隔（如 10s 高精度指标）

## 快速开始

### 1. 配置文件

复制示例配置并修改：

```bash
cp config/config.example.toml config.toml
```

编辑 `config.toml`，填入 UCloud 公钥/私钥、租户信息和采集目标：

```toml
[flame_api]
endpoint    = "https://api.ucloud.cn"
public_key  = "your_public_key"
private_key = "your_private_key"

[tenant]
company_id = 123
project_id = "org-xxxxxx"
az_group   = 1

[[scrape]]
product_key  = "cvm"
resource_ids = ["uhost-xxx", "uhost-yyy"]
metrics      = ["cpu_usage", "mem_usage"]
```

### 2. 构建并运行

```bash
go build -o ucloud-exporter .
./ucloud-exporter -config config.toml
```

### 3. 验证

访问 `http://localhost:9105/metrics` 查看暴露的指标：

```
# HELP cpu_usage UCloud cloud metric
# TYPE cpu_usage gauge
cpu_usage{product_key="cvm",resource_id="uhost-xxx",resource_name="test-vm"} 23.5 1720780800000
```

### 4. Prometheus 配置

在 Prometheus 配置中添加 scrape 目标：

```yaml
scrape_configs:
  - job_name: 'ucloud-exporter'
    scrape_interval: 60s
    static_configs:
      - targets: ['localhost:9105']
```

## 配置说明

### `[server]`
- `listen`：Exporter 监听地址（默认 `:9105`）
- `metrics_path`：Prometheus 抓取路径（默认 `/metrics`）

### `[flame_api]`
- `endpoint`：UCloud API 网关地址
- `timeout_ms`：单次请求超时（毫秒，默认 8000）
- `req_batch_max`：单批最大 MetricInfos 数量（默认 50，对齐上游限制）
- `concurrency`：后台轮询并发请求数（默认 4）
- `public_key` / `private_key`：UCloud 公钥/私钥（用于 API 签名）

### `[poller]`
- `interval_sec`：默认轮询间隔（秒，默认 60）
- `stale_multiplier`：过期倍数（默认 3，即 180s 未刷新视为过期）

### `[tenant]`
- `company_id`：公司 ID
- `project_id`：项目 ID（UCloud ProjectId）
- `az_group`：地域 ID

### `[[scrape]]`
每个 `[[scrape]]` 块定义一组采集目标：
- `product_key`：产品类型（cvm、rds、redis 等）
- `resource_ids`：资源 ID 列表
- `metrics`：指标名列表
- `tags`：可选，作用于本条目全部资源的标签过滤（`map[string][]string`）
- `poll_interval_sec`：可选，覆盖全局 `poller.interval_sec`

## 指标格式

暴露的指标名即为上游 `Metric` 字段，标签自动附加：
- `product_key`：产品类型
- `resource_id`：资源 ID
- `resource_name`：资源名称
- 上游返回的 `TagMap` 键值对（如 `core`、`device` 等）

示例：
```
cpu_usage{product_key="cvm",resource_id="uhost-xxx",resource_name="vm-1",core="0"} 12.3 1720780800000
```

## 架构设计

```
┌─────────────────────┐
│   Prometheus        │
│   (scrape /metrics) │
└──────────┬──────────┘
           │ HTTP GET
           ▼
┌─────────────────────┐
│   ucloud-exporter   │
│  ┌───────────────┐  │
│  │  HTTP Server  │  │  ← 同步返回内存中的样本
│  └───────┬───────┘  │
│          │          │
│  ┌───────▼───────┐  │
│  │  Collector    │  │  ← 实现 prometheus.Collector
│  │  (读 Store)   │  │
│  └───────────────┘  │
│          ▲          │
│  ┌───────┴───────┐  │
│  │   Store       │  │  ← 内存缓存（线程安全 map）
│  │   (样本缓存)   │  │
│  └───────▲───────┘  │
│          │          │
│  ┌───────┴───────┐  │
│  │   Poller      │  │  ← 后台定时轮询（独立 goroutine）
│  │   (定时刷新)   │  │     每个 scrape item 按自己的 interval 调度
│  └───────┬───────┘  │
│          │          │
│  ┌───────▼───────┐  │
│  │   Client      │  │  ← 基于 ucloud-sdk-go 的网关调用 + 自动分批
│  │   (SDK封装)   │  │
│  └───────┬───────┘  │
└──────────┼──────────┘
           │ HTTPS
           ▼
┌─────────────────────┐
│   UCloud API 网关    │
│   (QueryMetricData   │
│    SetInstant)       │
└─────────────────────┘
```

## 部署建议

1. **轮询间隔**：云监控标准指标原生粒度为 60s，建议 `poller.interval_sec = 60`；高精度指标可单独配置 10s
2. **并发控制**：`flame_api.concurrency` 根据上游 API QPS 限制调整（默认 4 足够大多数场景）
3. **过期策略**：`stale_multiplier = 3` 意味着样本 180s 未刷新时停止暴露，避免返回过期数据
4. **Prometheus scrape_interval**：建议与 `poller.interval_sec` 对齐（60s），避免重复抓取相同样本

## License

MIT
