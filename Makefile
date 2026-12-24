VERSION ?= $(shell git describe --tags --always --dirty 2>/dev/null || echo dev)
COMMIT := $(shell git rev-parse --short HEAD 2>/dev/null || echo unknown)
LDFLAGS := -s -w -X main.version=$(VERSION) -X main.commit=$(COMMIT)

LOCAL_TEST_HOST ?= 100.117.173.93

.PHONY: build build-web generate-types restart-example-local local local-test test check contracts release-check
build:
	CGO_ENABLED=0 go build -trimpath -ldflags '$(LDFLAGS)' -o bin/minicrond ./cmd/minicrond

build-web:
	cd web && npm run build

generate-types:
	go tool tygo generate --config tygo.yaml

restart-example-local:
	cd examples/local-test && ./stop.sh && ./start.sh

local:
	$(MAKE) build-web
	$(MAKE) build
	$(MAKE) restart-example-local
	@echo "web ui: http://$(LOCAL_TEST_HOST):7423"

test:
	go test ./...

check: test generate-types
	go vet ./...
	git diff --exit-code -- schema/minicrond.schema.json cmd/minicrond/openapi.json web/src/generated/model.ts

contracts:
	cmp schema/minicrond.schema.json cmd/minicrond/minicrond.schema.json
	go run ./cmd/openapi-gen | cmp - cmd/minicrond/openapi.json
	python3 -m json.tool cmd/minicrond/openapi.json >/dev/null

release-check: check contracts build
	sha256sum bin/minicrond > bin/sha256sums.txt
