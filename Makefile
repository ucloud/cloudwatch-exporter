SHELL=/bin/zsh
SERVICE = cloudwatch-exporter
CI_COMMIT_REF_NAME =
CI_COMMIT_SHORT_SHA =
LDFLAGS := -extldflags '-static' -n  -X 'main.Version=$(CI_COMMIT_REF_NAME)'  -X 'main.CommitSHA=$(CI_COMMIT_SHORT_SHA)' -X 'main.BuildTime=`date`'

GOBUILD ?= CGO_ENABLED=0 GOARCH=amd64 GOOS=linux go build --ldflags "$(LDFLAGS)"

.PHONY: build
build:
	$(GOBUILD) -o ./bin/${SERVICE}

