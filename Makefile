.PHONY: build run test lint clean docker-up docker-down migrate

build:
	go build -o bin/webhook-service ./cmd/server

run: build
	./bin/webhook-service

test:
	go test -v -race -count=1 ./...

test-cover:
	go test -v -race -coverprofile=coverage.out ./...
	go tool cover -html=coverage.out -o coverage.html

lint:
	golangci-lint run ./...

clean:
	rm -rf bin/ coverage.out coverage.html

docker-up:
	docker-compose up --build -d

docker-down:
	docker-compose down -v

migrate:
	psql "$(DATABASE_URL)" -f migrations/001_initial.sql
