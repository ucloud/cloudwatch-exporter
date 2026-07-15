SHELL=/bin/zsh
SERVICE = cloudwatch-exporter
VERSION = $(shell cat VERSION)
CI_COMMIT_REF_NAME =
CI_COMMIT_SHORT_SHA =
LDFLAGS := -extldflags '-static' -X 'main.Version=v$(VERSION)' -X 'main.CommitSHA=$(CI_COMMIT_SHORT_SHA)' -X 'main.BuildTime=$(shell date +%Y-%m-%d_%H:%M:%S)'

GOBUILD ?= CGO_ENABLED=0 GOARCH=amd64 GOOS=linux go build -ldflags "$(LDFLAGS)"

.PHONY: build
build:
	$(GOBUILD) -o ./bin/${SERVICE}

.PHONY: build-linux
build-linux:
	CGO_ENABLED=0 GOARCH=amd64 GOOS=linux go build -ldflags "$(LDFLAGS)" -o ./bin/${SERVICE}-linux-amd64

.PHONY: build-mac
build-mac:
	CGO_ENABLED=0 GOARCH=amd64 GOOS=darwin go build -ldflags "$(LDFLAGS)" -o ./bin/${SERVICE}-darwin-amd64

.PHONY: build-mac-arm
build-mac-arm:
	CGO_ENABLED=0 GOARCH=arm64 GOOS=darwin go build -ldflags "$(LDFLAGS)" -o ./bin/${SERVICE}-darwin-arm64

.PHONY: test
test:
	go test ./...

.PHONY: run
run:
	go run ./ -c ./config/config.example.toml

.PHONY: clean
clean:
	rm -rf ./bin ./pkg_build

.PHONY: pkg
pkg: build-linux
	@mkdir -p pkg_build
	@cp ./bin/${SERVICE}-linux-amd64 pkg_build/${SERVICE}
	@bash build_linux_pkg.sh amd64
