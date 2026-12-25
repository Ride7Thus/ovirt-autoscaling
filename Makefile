# Builds run in containers: the host needs only podman (or docker) and make.

ENGINE ?= $(shell command -v podman 2>/dev/null || command -v docker 2>/dev/null)
ifeq ($(ENGINE),)
$(error neither podman nor docker found in PATH)
endif

VERSION := $(shell sed -n 's/^__version__ = "\(.*\)"/\1/p' ovirt_autoscaling/__init__.py)
# local image name without registry (podman stores it as localhost/...); the units on the
# engine use the same name. To publish: make image IMAGE=<registry>/...
IMAGE ?= ovirt-autoscaling:$(VERSION)
LOCAL_IMAGE := localhost/ovirt-autoscaling:$(VERSION)
COMMIT := $(shell git describe --always --dirty --abbrev=7 2>/dev/null || echo unknown)
BUILD_DATE := $(shell date -u +%Y-%m-%dT%H:%M:%SZ)
BUILD_ARGS = --build-arg APP_VERSION=$(VERSION) --build-arg APP_COMMIT=$(COMMIT) --build-arg APP_BUILD_DATE=$(BUILD_DATE)
# podman builds OCI images by default, which drop HEALTHCHECK
ifneq ($(findstring podman,$(ENGINE)),)
BUILD_ARGS += --format docker
endif
# linux/amd64 to build the image and the venv RPM for x86_64 elsewhere
PLATFORM ?=

TTY := $(shell [ -t 0 ] && echo -it)
# lint, contract check and tests on SQLite, as the CI test jobs run them
CHECK = $(ENGINE) run --rm $(TTY) -v $(CURDIR):/src:ro -w /tmp docker.io/library/python:3.12 sh -euc '\
	cp -r /src /tmp/src && cd /tmp/src && rm -rf .venv && \
	pip install -q --disable-pip-version-check -r requirements-dev.txt -e . && \
	ruff check . && python -m ovirt_autoscaling.api.openapi --check && \
	export OVIRT_AUTOSCALING__DATABASE__URL=sqlite:////tmp/ovirt-autoscaling-test.db && \
	ovirt-autoscaling-setup db upgrade && alembic check && pytest -q'

.PHONY: help check image image-tar rpm srpm clean

help:
	@grep -E '^[a-z-]+:.*## ' $(MAKEFILE_LIST) | sed 's/:.*## /\t/' | column -t -s "$$(printf '\t')"

check: ## ruff, the OpenAPI contract and the tests (SQLite) in a python:3.12 container
	$(CHECK)

image: ## Build the service image $(IMAGE) (also tagged :latest)
	$(ENGINE) build $(if $(PLATFORM),--platform $(PLATFORM)) $(BUILD_ARGS) \
		-t $(IMAGE) -t $(firstword $(subst :, ,$(IMAGE))):latest -f container/Containerfile .

image-tar: ## Image tarball for the offline -image RPM (PLATFORM=linux/amd64 to cross-build)
	mkdir -p dist
	$(ENGINE) build $(if $(PLATFORM),--platform $(PLATFORM)) $(BUILD_ARGS) \
		-t $(LOCAL_IMAGE) -f container/Containerfile .
	$(ENGINE) save -o dist/ovirt-autoscaling-image.tar $(LOCAL_IMAGE)

rpm srpm: ## Build the (s)rpms in an EL9 container (PLATFORM=linux/amd64 for x86_64)
	./packaging/build-rpm.sh $@ $(VERSION) $(IMAGE) $(PLATFORM)

clean: ## Remove build output
	rm -rf dist build *.egg-info
