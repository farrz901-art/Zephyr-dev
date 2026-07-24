.PHONY: install
install:
	uv sync --locked --all-groups --all-packages

.PHONY: install-ci
install-ci:
	uv sync --locked --all-packages --group test

.PHONY: install-all
install-all:
	uv sync --locked --all-groups --all-packages --all-extras

.PHONY: install-full
install-full: install-all

.PHONY: install-dev-full
install-dev-full: install-all

.PHONY: install-ocr
install-ocr:
	uv sync --locked --all-groups --all-packages --extra paddleocr

.PHONY: lock
lock:
	uv lock --upgrade

.PHONY: tidy
tidy:
	uv run --locked --no-sync ruff format packages
	uv run --locked --no-sync ruff check --fix-only --show-fixes packages

PYTEST_MARKER_EXCLUSION = not auth_local_real and not auth_service_live and not auth_recovery_drill and not slow
# GitHub Actions sets CI=true. Keep CI serial by default, but make local runs parallel.
PYTEST_WORKERS ?= $(if $(CI),0,auto)
PYTEST_DIST ?= loadscope
PYTEST_XDIST_ARGS = --pytest-arg=-n --pytest-arg=$(PYTEST_WORKERS)

ifneq ($(PYTEST_WORKERS),0)
PYTEST_XDIST_ARGS += --pytest-arg=--dist=$(PYTEST_DIST)
endif

AUTH_PYTEST = uv run --locked --no-sync pytest -n 0
# The p45 filenames and env names are compatibility paths, not a current phase namespace.
AUTH_HEALTHCHECK = uv run --locked --no-sync python tools/p45_substrate_healthcheck.py
AUTH_RUNTIME_HOME = $(shell uv run --locked --no-sync python tools/p45_substrate_healthcheck.py --print-runtime-home)
AUTH_ENV_DIR = $(shell uv run --locked --no-sync python tools/p45_substrate_healthcheck.py --print-env-dir)
AUTH_COMPOSE_PATH = $(shell uv run --locked --no-sync python tools/p45_substrate_healthcheck.py --print-compose-path)
AUTH_COMPOSE_CONFIG = uv run --locked --no-sync python tools/p45_auth_compose_config.py
MIG01_INVENTORY = uv run --locked --no-sync python tools/kernel_p_phase6_mig01_inventory.py

.PHONY: check-format
check-format:
	uv run --locked --no-sync ruff format --check packages

.PHONY: lint
lint:
	uv run --locked --no-sync ruff check packages

.PHONY: typecheck
typecheck:
	uv run --locked --no-sync pyright
	uv run --locked --no-sync mypy packages

.PHONY: check-tools
check-tools:
	uv run --locked --no-sync python -c "import glob, py_compile; [py_compile.compile(p, doraise=True) for p in glob.glob('tools/*.py')]"

.PHONY: check-mig01-inventory
check-mig01-inventory:
	$(MIG01_INVENTORY) --check

.PHONY: check
check: check-format lint typecheck check-tools check-mig01-inventory

.PHONY: test-core
test-core:
	uv run --locked --no-sync python tools/pytest_target.py --marker-expr "$(PYTEST_MARKER_EXCLUSION)" --pytest-arg=--basetemp=.pytest_tmp_artifacts/core

.PHONY: test-contracts
test-contracts:
	uv run --locked --no-sync python tools/pytest_target.py --allow-no-tests --marker-expr "(contract) and ($(PYTEST_MARKER_EXCLUSION))" $(PYTEST_XDIST_ARGS) --pytest-arg=--basetemp=.pytest_tmp_artifacts/contracts

.PHONY: test-fixtures
test-fixtures:
	uv run --locked --no-sync python tools/pytest_target.py --allow-no-tests --marker-expr "(fixture) and ($(PYTEST_MARKER_EXCLUSION))" $(PYTEST_XDIST_ARGS) --pytest-arg=--basetemp=.pytest_tmp_artifacts/fixtures

.PHONY: test-uns
test-uns:
	uv run --locked --no-sync python tools/pytest_target.py --allow-no-tests --marker-expr "(uns) and ($(PYTEST_MARKER_EXCLUSION))" $(PYTEST_XDIST_ARGS) --pytest-arg=--basetemp=.pytest_tmp_artifacts/uns

.PHONY: test-it
test-it:
	uv run --locked --no-sync python tools/pytest_target.py --allow-no-tests --marker-expr "(it) and ($(PYTEST_MARKER_EXCLUSION))" $(PYTEST_XDIST_ARGS) --pytest-arg=--basetemp=.pytest_tmp_artifacts/it

.PHONY: test-connectors
test-connectors:
	uv run --locked --no-sync python tools/pytest_target.py --allow-no-tests --marker-expr "(connector) and ($(PYTEST_MARKER_EXCLUSION))" $(PYTEST_XDIST_ARGS) --pytest-arg=--basetemp=.pytest_tmp_artifacts/connectors

.PHONY: pytest-clean
pytest-clean:
	uv run --locked --no-sync python tools/pytest_tmp_cleanup.py

.PHONY: test-clean
test-clean: pytest-clean

.PHONY: test
test: test-core

.PHONY: build-smoke
build-smoke:
	uv build --all-packages

.PHONY: offline-proof
offline-proof:
	$(MAKE) check-tools
	$(MAKE) check-mig01-inventory

.PHONY: auth-substrate-up
auth-substrate-up:
	@echo Kernel-P authenticity runtime home: $(AUTH_RUNTIME_HOME)
	@echo Kernel-P authenticity runtime env dir: $(AUTH_ENV_DIR)
	@echo Kernel-P authenticity compose file: $(AUTH_COMPOSE_PATH)
	docker compose \
		--env-file "$(AUTH_RUNTIME_HOME)\env\.env.p45.local" \
		-f "$(AUTH_COMPOSE_PATH)" \
		up -d --quiet-pull

.PHONY: auth-substrate-down
auth-substrate-down:
	@echo Kernel-P authenticity runtime home: $(AUTH_RUNTIME_HOME)
	@echo Kernel-P authenticity runtime env dir: $(AUTH_ENV_DIR)
	@echo Kernel-P authenticity compose file: $(AUTH_COMPOSE_PATH)
	docker compose \
	  --env-file "$(AUTH_RUNTIME_HOME)\env\.env.p45.local" \
	  -f "$(AUTH_COMPOSE_PATH)" \
	  down --remove-orphans

.PHONY: auth-substrate-healthcheck
auth-substrate-healthcheck:
	$(AUTH_HEALTHCHECK) --tier all

.PHONY: auth-test-local-real
auth-test-local-real:
	$(AUTH_PYTEST) --auth-tier local-real -m auth_local_real

.PHONY: auth-test-service-live
auth-test-service-live:
	$(AUTH_PYTEST) --auth-tier service-live -m auth_service_live

.PHONY: auth-test-recovery-drill
auth-test-recovery-drill:
	$(AUTH_PYTEST) --auth-tier recovery-drill -m auth_recovery_drill

.PHONY: auth-compose-config
auth-compose-config:
	$(AUTH_COMPOSE_CONFIG)

.PHONY: auth-evidence-proof
auth-evidence-proof:
	$(AUTH_PYTEST) -m auth_contract

# Legacy aliases preserve existing operator scripts without granting P4.5 phase authority.
.PHONY: p45-substrate-up p45-auth-substrate-up
p45-substrate-up p45-auth-substrate-up: auth-substrate-up

.PHONY: p45-substrate-down p45-auth-substrate-down
p45-substrate-down p45-auth-substrate-down: auth-substrate-down

.PHONY: p45-substrate-healthcheck p45-auth-substrate-healthcheck
p45-substrate-healthcheck p45-auth-substrate-healthcheck: auth-substrate-healthcheck

.PHONY: p45-test-local-real p45-auth-test-local-real
p45-test-local-real p45-auth-test-local-real: auth-test-local-real

.PHONY: p45-test-service-live p45-auth-test-service-live
p45-test-service-live p45-auth-test-service-live: auth-test-service-live

.PHONY: p45-test-recovery-drill p45-auth-test-recovery-drill
p45-test-recovery-drill p45-auth-test-recovery-drill: auth-test-recovery-drill

.PHONY: p45-auth-compose-config
p45-auth-compose-config: auth-compose-config

.PHONY: p45-auth-evidence-proof
p45-auth-evidence-proof: auth-evidence-proof
