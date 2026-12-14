.PHONY: build docker test lint vuln

# the proxy and its operator tool (proxy/cmd), written to bin/
build:
	go build -o bin/mongodb-atlas-proxy ./proxy/cmd/mongodb-atlas-proxy
	go build -o bin/metaseed ./proxy/cmd/metaseed

docker:
	docker-compose up

test:
	go test -count 1 -race ./...

lint:
	GOGC=75 golangci-lint run --timeout 10m ./...

vuln:
	govulncheck ./...
