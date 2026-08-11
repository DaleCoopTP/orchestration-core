.PHONY: format-check build test vet staticcheck verify

GO_FILES := $(shell git ls-files --cached --others --exclude-standard -- '*.go' | while IFS= read -r file; do test -f "$$file" && printf '%s\n' "$$file"; done)

format-check:
	test -z "$(shell gofmt -l $(GO_FILES))"

build:
	go build ./...

test:
	go test ./...

vet:
	go vet ./...

staticcheck:
	go tool staticcheck ./...

verify: format-check build test vet staticcheck
