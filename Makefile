#! /usr/bin/make
#
# Makefile for Chorus
#
# Targets:
# - "depend" updates Go module dependencies and installs code/diagram generators
# - "gen" regenerates Goa and Goa-AI MCP server/client code from design/design.go
# - "diagram" renders diagram/Chorus Architecture.svg and diagram/design.json via mdl
# - "lint" runs go vet across all packages
# - "test" runs the Go test suite with the race detector, then "test-ui"
# - "test-ui" runs the dashboard's JavaScript tests (chorus/ui_*_test.mjs) with
#   Node.js
# - "release" regenerates code and diagrams, runs preflight checks, tags and pushes
#   the release, builds multi-arch release archives, publishes to GitHub, and
#   updates the Homebrew formula
# - "update-tap" writes Formula/chorus.rb for VERSION from dist/checksums.txt and
#   pushes it to github.com/goadesign/homebrew-tap (run by "release")
#
# Meta targets:
# - "all" is the default target; it runs "gen", "diagram", "lint", and "test"
#
MAJOR=1
MINOR=14
BUILD=1

VERSION=$(MAJOR).$(MINOR).$(BUILD)
RELEASE_TAG?=v$(VERSION)

GOPATH=$(shell go env GOPATH)
GOBIN_DIR=$(GOPATH)/bin
DIST_DIR=dist

.PHONY: all depend gen diagram lint test test-ui test-release release-preflight build-release-assets update-tap warm-proxy release
.NOTPARALLEL: release release-preflight build-release-assets update-tap warm-proxy

all: gen diagram lint test

depend:
	@echo "Updating Go module dependencies..."
	@mkdir -p "$(GOBIN_DIR)"
	@go get -u -v ./...
	@go mod tidy
	@GOBIN="$(GOBIN_DIR)" go install goa.design/goa/v3/cmd/goa@latest
	@GOBIN="$(GOBIN_DIR)" go install goa.design/model/cmd/mdl@latest

gen:
	@PATH="$(GOBIN_DIR):$$PATH" goa gen github.com/goadesign/chorus/design

diagram:
	@PATH="$(GOBIN_DIR):$$PATH" mdl svg github.com/goadesign/chorus/diagram -all -dir diagram -out diagram/design.json
	@PATH="$(GOBIN_DIR):$$PATH" mdl gen github.com/goadesign/chorus/diagram -out diagram/design.json

lint:
	@go vet ./...

test:
	@go test -race ./...
	@$(MAKE) --no-print-directory test-ui

test-ui:
	@node --test chorus/ui_*_test.mjs

test-release:
	@go test -count=1 -race ./...
	@$(MAKE) --no-print-directory test-ui

release-preflight: gen diagram lint test-release

build-release-assets:
	@rm -rf "$(DIST_DIR)"
	@mkdir -p "$(DIST_DIR)"
	@set -e; for target in "darwin amd64" "darwin arm64" "linux amd64" "linux arm64"; do \
		set -- $$target; \
		os="$$1"; \
		arch="$$2"; \
		stage="$(DIST_DIR)/stage_$${os}_$${arch}"; \
		mkdir -p "$$stage"; \
		CGO_ENABLED=0 GOOS="$$os" GOARCH="$$arch" go build -trimpath -ldflags="-s -w" -o "$$stage/chorus" ./cmd/chorus; \
		cp README.md LICENSE "$$stage/"; \
		go run ./scripts/release-archive "$$stage" "$(DIST_DIR)/chorus_$(VERSION)_$${os}_$${arch}.tar.gz"; \
		rm -rf "$$stage"; \
	done
	@cd "$(DIST_DIR)" && shasum -a 256 *.tar.gz > checksums.txt

update-tap:
	@tap="$$(mktemp -d)"; \
	gh repo clone goadesign/homebrew-tap "$$tap" -- --quiet --depth 1 && \
	scripts/homebrew-formula.sh "$(VERSION)" "$(DIST_DIR)/checksums.txt" > "$$tap/Formula/chorus.rb" && \
	git -C "$$tap" add Formula/chorus.rb && \
	if git -C "$$tap" diff --cached --quiet; then \
		echo "Homebrew formula is already at $(RELEASE_TAG)"; \
	else \
		git -C "$$tap" commit --quiet -m "Chorus $(RELEASE_TAG)" && \
		git -C "$$tap" push --quiet origin HEAD; \
	fi; \
	result=$$?; \
	rm -rf "$$tap"; \
	exit $$result

warm-proxy:
	@tag="$(RELEASE_TAG)"; \
	commit="$$(git rev-parse "refs/tags/$$tag^{commit}")"; \
	echo "Warming proxy.golang.org and sum.golang.org for github.com/goadesign/chorus@$$tag ($$commit)..."; \
	for i in $$(seq 1 30); do \
		if curl -fsSL "https://proxy.golang.org/github.com/goadesign/chorus/@v/$$commit.info" >/dev/null 2>&1 && \
		   curl -fsSL "https://sum.golang.org/lookup/github.com/goadesign/chorus@$$tag" >/dev/null 2>&1; then \
			break; \
		fi; \
		if [ "$$i" -eq 30 ]; then \
			echo "warning: proxy.golang.org or sum.golang.org did not index $$tag in time"; \
			break; \
		fi; \
		sleep 2; \
	done; \
	curl -fsSL "https://proxy.golang.org/github.com/goadesign/chorus/@v/$$tag.info" >/dev/null 2>&1 || true

release:
	@test "$$(git branch --show-current)" = "main" || (echo "error: release must run from main branch" && exit 1)
	@status="$$(git status --porcelain)"; \
	if [ -n "$$status" ]; then \
		echo "error: chorus repo has uncommitted changes:"; \
		echo "$$status"; \
		exit 1; \
	fi
	@if git rev-parse --verify --quiet "refs/tags/$(RELEASE_TAG)" >/dev/null; then \
		echo "error: local tag $(RELEASE_TAG) already exists"; \
		exit 1; \
	fi
	@if git ls-remote --exit-code --tags origin "refs/tags/$(RELEASE_TAG)" >/dev/null 2>&1; then \
		echo "error: remote tag $(RELEASE_TAG) already exists"; \
		exit 1; \
	fi
	sed 's/Version(".*")/Version("$(VERSION)")/' design/design.go > _tmp && mv _tmp design/design.go
	sed 's/Version(".*")/Version("$(VERSION)")/' diagram/model/model.go > _tmp && mv _tmp diagram/model/model.go
	set -e; for f in plugin.json .claude-plugin/plugin.json .claude-plugin/marketplace.json server.json npm/chorus/package.json; do \
		sed 's/"version": "[^"]*"/"version": "$(VERSION)"/' "$$f" > _tmp && mv _tmp "$$f"; \
	done
	$(MAKE) release-preflight
	@if [ -n "$$(git status --porcelain)" ]; then \
		git add .; \
		git commit -m "Release $(RELEASE_TAG)"; \
	fi
	git tag "$(RELEASE_TAG)"
	git push origin main
	git push origin "$(RELEASE_TAG)"
	$(MAKE) build-release-assets
	gh release create "$(RELEASE_TAG)" "$(DIST_DIR)"/*.tar.gz "$(DIST_DIR)/checksums.txt" \
		--repo goadesign/chorus \
		--title "Chorus $(RELEASE_TAG)" \
		--generate-notes
	$(MAKE) update-tap
	@rm -rf "$(DIST_DIR)"
	@$(MAKE) warm-proxy RELEASE_TAG="$(RELEASE_TAG)"
	@echo "Release $(RELEASE_TAG) complete"
