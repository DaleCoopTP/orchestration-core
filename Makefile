.PHONY: format-check build test test-integration vet staticcheck verify verify-integration compose-config compose-build compose-smoke compose-failover e2e-build test-e2e test-e2e-full verify-e2e load-test

GO_FILES := $(shell git ls-files --cached --others --exclude-standard -- '*.go' | while IFS= read -r file; do test -f "$$file" && printf '%s\n' "$$file"; done)

format-check:
	test -z "$(shell gofmt -l $(GO_FILES))"

build:
	go build ./...

test:
	go test ./...

test-integration:
	go test -tags=integration -count=1 ./test/integration/...

vet:
	go vet ./...

staticcheck:
	go tool staticcheck ./...

verify: format-check build test vet staticcheck

verify-integration: verify test-integration

compose-config:
	docker compose config --quiet
	docker compose -f compose.yaml -f compose.scale.yaml config --quiet
	go test -tags=compose ./test/compose

compose-build: compose-config
	docker compose build

compose-smoke:
	./test/compose/smoke.sh

compose-failover:
	./test/compose/failover.sh

e2e-build:
	docker compose -f compose.yaml -f test/e2e/compose.e2e.yaml build

test-e2e: e2e-build
	go test -count=1 -tags=e2e ./test/e2e/...

test-e2e-full: e2e-build
	E2E_FULL=1 go test -count=1 -tags=e2e ./test/e2e/...

verify-e2e: verify compose-config test-e2e
	E2E_FULL=1 go test -count=1 -tags=e2e ./test/e2e/...

load-test:
	./test/load/run.sh
