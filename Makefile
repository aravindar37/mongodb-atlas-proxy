.PHONY: build docker test lint vuln

build:
	go build -o bin/mongodb-atlas-proxy .

docker:
	docker-compose up

test:
	go test -count 1 -race ./...

lint:
	GOGC=75 golangci-lint run --timeout 10m ./...

vuln:
	govulncheck ./...
