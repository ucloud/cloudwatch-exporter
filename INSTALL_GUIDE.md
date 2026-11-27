# CloudWatch Exporter 安装指南

本文介绍 CloudWatch Exporter 二进制包的安装、配置和启动方式。

> 安全提示：不要将 Exporter 直接暴露到公网。

## 1. 环境要求

- Linux amd64
- 可访问 CloudWatch API
- 可访问 UCloud API 密钥管理页面获取公钥和私钥

## 2. 解压

```bash
tar -zxf cloudwatch-exporter-v1.0.3-linux-amd64.tar.gz
cd cloudwatch-exporter
```

压缩包包含：

| 文件 | 说明 |
| --- | --- |
| `cloudwatch-exporter` | 二进制程序 |
| `config.toml` | 配置文件 |
| `INSTALL_GUIDE.md` | 安装指南 |

## 3. 配置

编辑 `config.toml`：

```toml
[server]
listen       = ":9105"
metrics_path = "/metrics"

[data_source]
endpoint    = "https://api.ucloud.cn"
timeout_ms  = 30000
concurrency = 20

[credential]
public_key  = "YOUR_PUBLIC_KEY"
private_key = "YOUR_PRIVATE_KEY"

[log]
level = "info"
file  = "stdout"

[poller]
stale_multiplier            = 3
sync_resources_interval_sec = 600

[[scrape]]
project_id      = "org-xxxxxx"
region          = "cn-bj2"
product_key     = "uhost"
resource_ids    = ["uhost-xxx"]
metrics         = ["uhost_cpu_used"]
all_resource_id = false
all_metrics     = false
```

### 资源与指标

- 指定资源：`resource_ids = ["uhost-xxx"]`，同时保持 `all_resource_id = false`。
- 自动获取产品下全部资源：设置 `all_resource_id = true`，此时 `resource_ids` 可不填。
- 指定指标：`metrics = ["uhost_cpu_used"]`，同时保持 `all_metrics = false`。
- 自动采集产品全部指标：设置 `all_metrics = true`，此时 `metrics` 可不填。

### 环境变量

环境变量优先于配置文件：

```bash
export PUBLIC_KEY="your_public_key"
export PRIVATE_KEY="your_private_key"
```

### 关联资源

在源 `[[scrape]]` 中配置：

```toml
related_resources = ["ulbvserver", "eip"]
```

关联资源会采集对应产品的全部指标，并输出 `source_resource_id` 和 `source_resource_name` label。

### label 别名

```toml
label_aliases = { "ucs:general.ParentResourceID" = "parent_resource_id" }
```

源名称大小写敏感。不要直接使用 `/metrics` 中经过转义的 label 名；源名称写错时别名不会生效，日志会输出 WARN。

## 4. 启动

```bash
# 使用默认配置
./cloudwatch-exporter

# 指定配置文件
./cloudwatch-exporter -c config.toml

# 覆盖监听端口
./cloudwatch-exporter -c config.toml -p 9106

# 通过环境变量传入凭证
PUBLIC_KEY=your_public_key PRIVATE_KEY=your_private_key \
  ./cloudwatch-exporter -c config.toml
```

| 参数 | 默认 | 说明 |
| --- | --- | --- |
| `-c` | `config.toml` | 配置文件路径 |
| `-p` | 配置文件中的端口 | 覆盖监听端口 |

## 5. 验证

```bash
curl http://localhost:9105/health
curl http://localhost:9105/metrics
curl http://localhost:9105/self/metrics
```

`/health` 返回 `OK` 表示进程正常。`/metrics` 返回业务指标，`/self/metrics` 返回进程和 Go runtime 指标。

## 6. Prometheus 接入

```yaml
scrape_configs:
  - job_name: cloudwatch-exporter
    static_configs:
      - targets: ["<exporter-ip>:9105"]
```

## 7. 日志

默认输出到标准输出。需要写入文件时配置：

```toml
[log]
level       = "info"
file        = "/var/log/cloudwatch-exporter.log"
max_size    = 10
max_backups = 7
max_age     = 7
compress    = false
```

日志文件大小单位为 MB。`max_size`、`max_backups`、`max_age` 和 `compress` 仅在 `file` 不为 `stdout` 时生效。
