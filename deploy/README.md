# Prometheus + Grafana 部署

本目录提供 Prometheus 和 Grafana 的 `docker-compose` 部署配置。

Exporter 不包含在该 compose 中，需要单独部署，并由 Prometheus 远程抓取。

## 目录

```text
deploy/
├── docker-compose.yml
├── .env.example
├── docker-daemon.json
├── prometheus/prometheus.yml
└── grafana/provisioning/
    ├── datasources/datasource.yml
    └── dashboards/
        ├── dashboards.yml
        └── ucloud-overview.json
```

## 部署

1. 将 `deploy/` 复制到监控服务器：

   ```bash
   scp -r deploy/ root@<monitoring-host>:/opt/monitoring
   ssh root@<monitoring-host>
   cd /opt/monitoring
   ```

2. 创建环境变量文件：

   ```bash
   cp .env.example .env
   vim .env
   ```

   修改 `GRAFANA_ADMIN_USER` 和 `GRAFANA_ADMIN_PASSWORD`。

3. 修改 Exporter 地址：

   ```bash
   vim prometheus/prometheus.yml
   ```

   将 `targets` 中的 `EXPORTER_HOST` 替换为 Exporter 实际地址：

   ```yaml
   targets: ["<exporter-ip>:9105"]
   ```

4. 启动服务：

   ```bash
   docker-compose up -d
   ```

5. 如需使用镜像加速器，配置 `docker-daemon.json`：

   ```bash
   sudo mkdir -p /etc/docker
   sudo cp docker-daemon.json /etc/docker/daemon.json
   sudo systemctl daemon-reload
   sudo systemctl restart docker
   ```

   如果 `/etc/docker/daemon.json` 已存在，请合并 `registry-mirrors`，不要直接覆盖。

## 访问

| 服务 | 地址 |
| --- | --- |
| Grafana | `http://<monitoring-host>:3000` |
| Prometheus | `http://<monitoring-host>:9090` |

Grafana 会自动加载 Prometheus 数据源和 `UCloud 云监控总览` 仪表盘。

## 验证

```bash
docker-compose ps
curl -s 'http://localhost:9090/api/v1/query?query=up{job="ucloud-exporter"}'
```

`up{job="ucloud-exporter"}` 的值为 `1` 表示抓取成功。

Exporter 必须监听 `:9105` 或 `0.0.0.0:9105`，并确保监控服务器可访问该端口。

## 运维

```bash
docker-compose logs -f prometheus
docker-compose restart prometheus
docker-compose down
docker-compose down -v
```

`docker-compose down` 保留数据卷；`docker-compose down -v` 会同时删除 Prometheus 和 Grafana 数据。
