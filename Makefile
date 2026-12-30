VERSION ?= $(shell git describe --tags --always --dirty 2>/dev/null || echo dev)
COMMIT := $(shell git rev-parse --short HEAD 2>/dev/null || echo unknown)

LOCAL_TEST_HOST ?= 100.117.173.93

.PHONY: build build-web generate-types restart-example-local local test check contracts release-check
build:
	mkdir -p bin
	MINICROND_VERSION=$(VERSION) MINICROND_COMMIT=$(COMMIT) cargo build --locked --release
	cp --remove-destination target/release/minicrond bin/minicrond

build-web:
	cd web && npm run build

generate-types:
	cd ports/go && go tool tygo generate --config tygo.yaml

restart-example-local:
	cd examples/local-test && ./stop.sh && ./start.sh

local:
	$(MAKE) build-web
	$(MAKE) build
	$(MAKE) restart-example-local
	@echo "web ui: http://$(LOCAL_TEST_HOST):7423"

test:
	cargo test --locked
	taskset -c 0 cargo test --locked --lib daemon

check: test
	cd web && npm run check && npm test
	git diff --exit-code -- schema/minicrond.schema.json schema/openapi.json web/src/generated/model.ts

contracts:
	python3 -m json.tool schema/minicrond.schema.json >/dev/null
	python3 -m json.tool schema/openapi.json >/dev/null
	cmp schema/minicrond.schema.json ports/go/cmd/minicrond/minicrond.schema.json
	cmp schema/openapi.json ports/go/cmd/minicrond/openapi.json

release-check: check contracts build
	sha256sum bin/minicrond > bin/sha256sums.txt
