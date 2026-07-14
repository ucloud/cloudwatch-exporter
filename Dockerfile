# Build stage
FROM golang:1.22-alpine AS builder

WORKDIR /build

# 安装构建依赖
RUN apk add --no-cache git make

# 复制 go.mod 和 go.sum
COPY go.mod go.sum ./
RUN go mod download

# 复制源代码
COPY . .

# 构建静态二进制
RUN CGO_ENABLED=0 GOOS=linux GOARCH=amd64 go build \
    -ldflags="-s -w" \
    -o /build/cloudwatch-exporter \
    .

# Runtime stage
FROM alpine:3.19

WORKDIR /app

# 安装运行依赖
RUN apk add --no-cache ca-certificates tzdata && \
    cp /usr/share/zoneinfo/Asia/Shanghai /etc/localtime && \
    echo "Asia/Shanghai" > /etc/timezone

# 从构建阶段复制二进制
COPY --from=builder /build/cloudwatch-exporter /app/cloudwatch-exporter

# 创建配置目录
RUN mkdir -p /etc/cloudwatch-exporter

# 暴露 Prometheus metrics 端口（默认 9105）
EXPOSE 9105

# 健康检查
HEALTHCHECK --interval=30s --timeout=3s --start-period=5s --retries=3 \
    CMD wget --quiet --tries=1 --spider http://localhost:9105/metrics || exit 1

ENTRYPOINT ["/app/cloudwatch-exporter"]
CMD ["--config=/etc/cloudwatch-exporter/config.toml"]
