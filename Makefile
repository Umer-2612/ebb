IMG ?= ghcr.io/umer-2612/ebb:dev
CHAT_IMG ?= ghcr.io/umer-2612/ebb-chat:dev
KIND_CLUSTER ?= ebb

LOCALBIN ?= $(shell pwd)/bin
CONTROLLER_GEN ?= $(LOCALBIN)/controller-gen
SETUP_ENVTEST ?= $(LOCALBIN)/setup-envtest
CONTROLLER_TOOLS_VERSION ?= v0.23.0
SETUP_ENVTEST_VERSION ?= release-0.23
ENVTEST_K8S_VERSION ?= 1.37.0

# Nested modules (the SDK and examples) are picked up as they are added.
SUBMODULES := $(patsubst %/go.mod,%,$(wildcard sdk/go/go.mod examples/*/go.mod))
MODULES := . $(SUBMODULES)

.PHONY: help
help: ## Show targets
	@grep -E '^[a-zA-Z_-]+:.*?## ' $(MAKEFILE_LIST) | awk 'BEGIN {FS = ":.*?## "}; {printf "  %-16s %s\n", $$1, $$2}'

##@ Development

.PHONY: generate
generate: controller-gen ## Generate deepcopy code
	$(CONTROLLER_GEN) object paths="./api/..."

.PHONY: manifests
manifests: controller-gen ## Generate CRD and RBAC manifests
	$(CONTROLLER_GEN) crd rbac:roleName=ebb-manager paths="./..." output:crd:artifacts:config=config/crd/bases output:rbac:artifacts:config=config/rbac
	@if [ -d charts/ebb/crds ]; then cp config/crd/bases/ebb.umer.dev_drainpolicies.yaml charts/ebb/crds/; fi

.PHONY: fmt
fmt: ## Run gofmt
	@for m in $(MODULES); do (cd $$m && go fmt ./...); done

.PHONY: lint
lint: ## Run golangci-lint on every module
	@for m in $(MODULES); do echo "lint $$m"; (cd $$m && golangci-lint run --config $(CURDIR)/.golangci.yml ./...) || exit 1; done

.PHONY: test
test: setup-envtest ## Unit and envtest suites with coverage
	KUBEBUILDER_ASSETS="$$($(SETUP_ENVTEST) use $(ENVTEST_K8S_VERSION) --bin-dir $(LOCALBIN) -p path)" \
		go test -race -coverprofile=cover.out ./...
	@for m in $(SUBMODULES); do echo "test $$m"; (cd $$m && go test -race -coverprofile=cover.out ./...) || exit 1; done

.PHONY: e2e
e2e: ## Run the kind e2e suite (needs docker and kind)
	go test -tags e2e -timeout 30m -v ./test/e2e/...

##@ Build

.PHONY: build
build: ## Build the manager binary
	go build -o $(LOCALBIN)/manager ./cmd/manager

.PHONY: docker-build
docker-build: ## Build controller and chat images
	docker build -t $(IMG) .
	@if [ -f examples/chat/Dockerfile ]; then docker build -t $(CHAT_IMG) -f examples/chat/Dockerfile .; fi

.PHONY: kind-load
kind-load: docker-build ## Load images into the kind cluster
	kind load docker-image $(IMG) $(CHAT_IMG) --name $(KIND_CLUSTER)

.PHONY: deploy
deploy: ## Install CRD and controller into the current kube context
	kubectl apply -k config/default

##@ Tools

$(LOCALBIN):
	mkdir -p $(LOCALBIN)

.PHONY: controller-gen
controller-gen: $(LOCALBIN)
	@test -x $(CONTROLLER_GEN) || GOBIN=$(LOCALBIN) go install sigs.k8s.io/controller-tools/cmd/controller-gen@$(CONTROLLER_TOOLS_VERSION)

.PHONY: setup-envtest
setup-envtest: $(LOCALBIN)
	@test -x $(SETUP_ENVTEST) || GOBIN=$(LOCALBIN) go install sigs.k8s.io/controller-runtime/tools/setup-envtest@$(SETUP_ENVTEST_VERSION)
