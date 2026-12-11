NAME:=graphite-clickhouse
DESCRIPTION:="Graphite cluster backend with ClickHouse support"
MODULE:=github.com/lomik/graphite-clickhouse

GO ?= go
export GO111MODULE := on
TEMPDIR:=$(shell mktemp -d)

DEVEL ?= 0
ifeq ($(DEVEL), 0)
VERSION:=$(shell sh -c 'grep "const Version" $(NAME).go  | cut -d\" -f2')
else
VERSION:=$(shell sh -c 'git describe --always --tags | sed -e "s/^v//i"')
endif

SRCS:=$(shell find . -name '*.go')

all: $(NAME)

.PHONY: clean
clean:
	rm -f $(NAME) $(NAME)-client
	rm -rf out
	rm -f *deb *rpm
	rm -f sha256sum md5sum

$(NAME): $(SRCS)
	$(GO) build -ldflags '-X main.BuildVersion=$(VERSION)' $(MODULE) 

debug: $(SRCS)
	$(GO) build -ldflags '-X main.BuildVersion=$(VERSION)' -gcflags=all='-N -l' $(MODULE)

deploy/doc/graphite-clickhouse.conf: $(NAME)
	./$(NAME) -config-print-default > $@

doc/config.md: deploy/doc/graphite-clickhouse.conf deploy/doc/config.md
	@echo 'Generating $@...'
	@printf '[//]: # (This file is built out of deploy/doc/config.md, please do not edit it manually)  \n' > $@
	@printf '[//]: # (To rebuild it run `make config`)\n\n' >> $@
	@cat deploy/doc/config.md >> $@
	@printf '\n```toml\n' >> $@
	@cat deploy/doc/graphite-clickhouse.conf >> $@
	@printf '```\n' >> $@

config: doc/config.md

# run after prometheus upgrade
prometheus/ui:
	vendor_prometheus_ui.sh

test:
	$(GO) test -race ./...

e2e-test: $(NAME)
	$(GO) build $(MODULE)/cmd/e2e-test

client: $(NAME)
	$(GO) build $(MODULE)/cmd/graphite-clickhouse-client

gox-build: out/$(NAME)-linux-amd64 out/$(NAME)-linux-arm64 out/root/etc/$(NAME)/$(NAME).conf

ARCH = amd64 arm64
out/$(NAME)-linux-%: out $(SRCS)
	GOOS=linux GOARCH=$* $(GO) build -ldflags '-X main.BuildVersion=$(VERSION)' -o $@ $(MODULE)

out:
	mkdir -p out

out/root/etc/$(NAME)/$(NAME).conf: $(NAME)
	mkdir -p "$(shell dirname $@)"
	./$(NAME) -config-print-default > $@

nfpm-deb: gox-build
	$(MAKE) nfpm-build-deb ARCH=amd64
	$(MAKE) nfpm-build-deb ARCH=arm64
nfpm-rpm: gox-build
	$(MAKE) nfpm-build-rpm ARCH=amd64
	$(MAKE) nfpm-build-rpm ARCH=arm64

nfpm-build-%: nfpm.yaml
	NAME=$(NAME) DESCRIPTION=$(DESCRIPTION) ARCH=$(ARCH) VERSION_STRING=$(VERSION) nfpm package --packager $*

# packagecloud push targets fail closed: a missing token, missing packages or
# a failing `package_cloud push` must fail the build, never silently skip.
# The package lists are expanded inside the recipe (at recipe time, not at
# parse time), so `make nfpm-deb packagecloud-push-deb` in a single
# invocation pushes the packages the first target has just built.
#
# Package file names do not carry $(VERSION) verbatim: nfpm parses VERSION as
# semver (version_schema defaults to semver) and renders the prerelease after
# the first '-' as '~<pre>' in a deb name and '~<pre with - replaced by _>' in
# an rpm name (nfpm v2.40.0 deb.go ConventionalFileName, rpm.go formatVersion;
# verified against real v2.40.0 output). DEVEL=1, whose VERSION is `git
# describe` output like 0.14.0-31-gab2d8108, therefore names the packages
# graphite-clickhouse_0.14.0~31-gab2d8108_amd64.deb and
# graphite-clickhouse-0.14.0~31_gab2d8108-1.x86_64.rpm. A release version has
# no '-' and passes through unchanged. VERSION is always v-less here (the
# DEVEL branch strips the tag's leading 'v', the release branch reads
# `const Version`), which is what the substitutions below assume; any other
# shape fails closed and the message names the pattern that was expected.
DEB_NAME_VERSION := $(shell printf %s '$(VERSION)' | sed 's/-/~/')
RPM_NAME_VERSION := $(shell printf %s '$(VERSION)' | sed -e 's/-/~/' -e 's/-/_/g')

# stop on the first failing command; push failures must abort the recipe
.SHELLFLAGS := -ec

.PHONY: packagecloud-push-rpm
packagecloud-push-rpm:
	@pkgs="$(wildcard $(NAME)-$(RPM_NAME_VERSION)-1.*.rpm)"; \
	test -n "$$pkgs" || { echo "packagecloud-push-rpm: no packages matching $(NAME)-$(RPM_NAME_VERSION)-1.*.rpm - build them with 'make nfpm-rpm' first" >&2; exit 1; }; \
	for pkg in $$pkgs; do \
		package_cloud push $(REPO)/el/7 $${pkg} || exit 1; \
		package_cloud push $(REPO)/el/8 $${pkg} || exit 1; \
		package_cloud push $(REPO)/el/9 $${pkg} || exit 1; \
	done

.PHONY: packagecloud-push-deb
packagecloud-push-deb:
	@pkgs="$(wildcard $(NAME)_$(DEB_NAME_VERSION)_*.deb)"; \
	test -n "$$pkgs" || { echo "packagecloud-push-deb: no packages matching $(NAME)_$(DEB_NAME_VERSION)_*.deb - build them with 'make nfpm-deb' first" >&2; exit 1; }; \
	for pkg in $$pkgs; do \
		package_cloud push $(REPO)/ubuntu/xenial   $${pkg} || exit 1; \
		package_cloud push $(REPO)/ubuntu/bionic   $${pkg} || exit 1; \
		package_cloud push $(REPO)/ubuntu/focal    $${pkg} || exit 1; \
		package_cloud push $(REPO)/debian/stretch  $${pkg} || exit 1; \
		package_cloud push $(REPO)/debian/buster   $${pkg} || exit 1; \
		package_cloud push $(REPO)/debian/bullseye $${pkg} || exit 1; \
	done

# push only when PACKAGECLOUD_TOKEN is set (CI or a local run with a token);
# without a token the push cannot happen at all, and that is an error
packagecloud-push:
ifneq ($(strip $(PACKAGECLOUD_TOKEN)),)
	@$(MAKE) packagecloud-push-rpm
	@$(MAKE) packagecloud-push-deb
else
	@echo "PACKAGECLOUD_TOKEN is not set - refusing to push to packagecloud" >&2
	@exit 1
endif

packagecloud-autobuilds:
	$(MAKE) packagecloud-push REPO=go-graphite/autobuilds

packagecloud-stable:
	$(MAKE) packagecloud-push REPO=go-graphite/stable

sum-files: | sha256sum md5sum

md5sum:
	md5sum $(wildcard $(NAME)_$(VERSION)*.deb) $(wildcard $(NAME)-$(VERSION)*.rpm) > md5sum

sha256sum:
	sha256sum $(wildcard $(NAME)_$(VERSION)*.deb) $(wildcard $(NAME)-$(VERSION)*.rpm) > sha256sum

.PHONY: lint
lint:
	golangci-lint run
