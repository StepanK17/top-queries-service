.PHONY: test race run compose-up compose-down compose-logs e2e-smoke producer load-events load-http metrics top

test:
	go test ./...

race:
	go test -race ./...

run:
	go run ./cmd/top-queries-service

compose-up:
	docker compose up -d --build

compose-down:
	docker compose down

compose-logs:
	docker compose logs -f top-queries-service

e2e-smoke:
	sh ./scripts/e2e-smoke.sh

producer:
	go run ./cmd/search-event-producer -query "iphone 15" -session-id "local-session" -count 3

load-events:
	go run ./cmd/load-generator -total 10000 -rps 1000 -batch-size 100 -cardinality 100 -sources 10000

load-http:
	go run ./cmd/http-load -duration 30s -concurrency 16

top:
	curl -s 'http://127.0.0.1:8080/v1/top-queries?limit=10'

metrics:
	curl -s 'http://127.0.0.1:8080/metrics'
