.PHONY: test vet fmt tidy build docker-build

test:
	go test ./...

vet:
	go vet ./...

fmt:
	gofmt -w *.go

tidy:
	go mod tidy

build:
	CGO_ENABLED=0 GOOS=linux GOARCH=arm64 \
		go build -trimpath -ldflags="-s -w" -o bin/bootstrap .

docker-build:
	docker build --platform linux/arm64 -t sde-airflow-dev-notifications:local .
