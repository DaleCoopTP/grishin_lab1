.PHONY: run generate migrate migrate-down test test-integration lint

TEST_FLAGS ?=
GOLANGCI_LINT ?= golangci-lint
PROTOC ?= protoc

PROTO_SOURCE := contracts/proto
PROTO_OUTPUT := internal/generated
PUSH_GO_PACKAGE := github.com/DaleCoopTP/grishin_lab1/internal/generated/push/v1

generate:
	go tool oapi-codegen -config api/oapi-codegen.yaml contracts/openapi/trip-service.openapi.yaml
	go generate ./internal/...
	@set -eu; tool_dir=$$(mktemp -d); \
		trap 'rm -f "$$tool_dir/protoc-gen-go" "$$tool_dir/protoc-gen-go-grpc"; rmdir "$$tool_dir"' EXIT; \
		go build -o "$$tool_dir/" google.golang.org/protobuf/cmd/protoc-gen-go google.golang.org/grpc/cmd/protoc-gen-go-grpc; \
		$(PROTOC) -I $(PROTO_SOURCE) \
			--plugin=protoc-gen-go="$$tool_dir/protoc-gen-go" \
			--plugin=protoc-gen-go-grpc="$$tool_dir/protoc-gen-go-grpc" \
			--go_out=$(PROTO_OUTPUT) --go_opt=paths=source_relative \
			--go_opt=Mpush/v1/push.proto=$(PUSH_GO_PACKAGE) \
			--go-grpc_out=$(PROTO_OUTPUT) --go-grpc_opt=paths=source_relative \
			--go-grpc_opt=Mpush/v1/push.proto=$(PUSH_GO_PACKAGE) \
			$(PROTO_SOURCE)/trip/v1/trip_service.proto $(PROTO_SOURCE)/push/v1/push.proto

migrate:
	@set -a; . ./.env; set +a; go tool goose -dir migrations postgres "$$DATABASE_URL" up

migrate-down:
	@set -a; . ./.env; set +a; go tool goose -dir migrations postgres "$$DATABASE_URL" down

run:
	@set -a; . ./.env.example; . ./.env; set +a; go run ./cmd/trip-service

test:
	@set -eu; profile=$$(mktemp); trap 'rm -f "$$profile"' EXIT; \
		go test -race $(TEST_FLAGS) -coverprofile="$$profile" ./...; \
		summary=$$(go tool cover -func="$$profile"); printf '%s\n' "$$summary" | tail -n 1

test-integration:
	@: "$${TEST_DATABASE_URL:?set TEST_DATABASE_URL to a migrated test database}"
	go test -race $(TEST_FLAGS) -tags=integration ./internal/integration ./internal/infra/postgres/transaction

lint:
	$(GOLANGCI_LINT) run ./...
