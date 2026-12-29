GO ?= go
ARM ?= reference
CAND ?=
ROUNDS ?= 7
WARMUP ?= 2
SEED ?= 20261230

.PHONY: build test vet fmt-check eval

build:
	cd environment && $(GO) build ./...

test:
	cd environment && $(GO) test ./... -count=1

vet:
	cd environment && $(GO) vet ./...

fmt-check:
	@test -z "$$(gofmt -l environment/internal/engine environment/halyard.go environment/wire environment/cmd)" && echo "gofmt clean"

eval:
	cd tests && $(GO) run ./harness -root .. -arm $(ARM) $(if $(CAND),-cand "$(CAND)",) -rounds $(ROUNDS) -warmup $(WARMUP) -seed $(SEED) $(if $(JSON),-json "$(JSON)",) $(if $(CSV),-csv "$(CSV)",) $(if $(BUILD_LOG),-build-log "$(BUILD_LOG)",) $(if $(MUTANTS_JSON),-mutants-json "$(MUTANTS_JSON)",) $(if $(CHAOS_JSON),-chaos-json "$(CHAOS_JSON)",)
