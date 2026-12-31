SHELL := /bin/bash
VERSION ?= 1.2.2
IMAGE ?= agentcd:$(VERSION)
GO ?= go
BUILD := $(GO) build -mod=readonly -trimpath -ldflags="-s -w -X main.version=$(VERSION)"
export VERSION IMAGE

.PHONY: all build image fmt check test race verify e2e e2e-ops e2e-ha e2e-platform e2e-maintenance e2e-autonomy e2e-effects e2e-hooks e2e-rebaseline e2e-reconcile-template e2e-exec-startup e2e-stateful e2e-bundle e2e-replacement demo demo-progressive demo-agent site-check package package-all
all: build
build:
	mkdir -p bin
	CGO_ENABLED=0 $(BUILD) -o bin/agentcd ./cmd/agentcd
	CGO_ENABLED=0 $(BUILD) -o bin/agentctl ./cmd/agentctl
image: build
	bash scripts/image.sh
fmt:
	gofmt -w api cmd examples/orders internal skills
check:
	@test -z "$$(gofmt -l api cmd examples/orders internal skills)" || { gofmt -l api cmd examples/orders internal skills; exit 1; }
	$(GO) mod verify
	$(GO) vet ./...
test:
	$(GO) test -count=1 ./...
race:
	$(GO) test -count=1 -race ./...
verify: check test race
demo: image
	AGENTCD_DEMO_ONLY=1 bash test/e2e/run.sh
demo-progressive: image
	AGENTCD_DEMO_ONLY=1 AGENTCD_WITH_GATEWAY=1 bash test/e2e/run.sh
demo-agent: image
	AGENTCD_DEMO_ONLY=1 AGENTCD_WITH_GATEWAY=1 AGENTCD_APPLICATIONS=1 bash test/e2e/run.sh
e2e: image
	bash test/e2e/run.sh
e2e-platform: image
	AGENTCD_PLATFORM=1 bash test/e2e/run.sh
e2e-maintenance: image
	$(GO) test -tags=integration -count=1 -v -run '^TestLifecycleYear$$' ./internal/controller
	AGENTCD_MAINTENANCE=1 bash test/e2e/run.sh
e2e-autonomy: image
	AGENTCD_AUTONOMY=1 bash test/e2e/run.sh
e2e-effects: image
	AGENTCD_EFFECTS=1 bash test/e2e/run.sh
e2e-hooks: image
	AGENTCD_HOOKS=1 bash test/e2e/run.sh
e2e-rebaseline: image
	AGENTCD_REBASELINE=1 bash test/e2e/run.sh
e2e-reconcile-template: image
	AGENTCD_TEMPLATE_RECONCILE=1 bash test/e2e/run.sh
e2e-exec-startup: image
	AGENTCD_EXEC_STARTUP=1 bash test/e2e/run.sh
e2e-stateful: image
	AGENTCD_STATEFUL=1 bash test/e2e/run.sh
e2e-bundle: image
	AGENTCD_BUNDLE=1 bash test/e2e/run.sh
.PHONY: e2e-argocd
e2e-argocd: image
	AGENTCD_ARGO=1 bash test/e2e/run.sh
e2e-replacement: image
	AGENTCD_REPLACEMENT=1 bash test/e2e/run.sh
e2e-ops: image
	AGENTCD_OPERATIONS=1 bash test/e2e/run.sh
e2e-ha: image
	AGENTCD_NODE_FAILURE=1 bash test/e2e/run.sh
package: image
	bash scripts/package.sh
site-check: build
	cd website && npm ci --ignore-scripts --no-audit --no-fund && npm run check
package-all: image site-check
	bash scripts/package.sh all
