.PHONY: build run test clean

build:
	go build -o ucloud-exporter .

run:
	./ucloud-exporter -config config.toml

test:
	go test ./...

clean:
	rm -f ucloud-exporter

install:
	go install .
