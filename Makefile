UV ?= uv
# The Python tests that the installed sdk-python can check, as the first Python job of CI does.
PYTHON_TESTS ?= tests/test_comparison.py tests/test_store.py

.PHONY: format lint-code

format:
	cargo fmt --all
	cd python && $(UV) run --no-sync ruff format .

lint-code:
	cargo fmt --all -- --check
	cargo clippy --workspace --tests -- -D warnings
	cargo clippy --workspace --no-default-features --features tls-aws-lc --tests -- -D warnings
	cd python && $(UV) run --no-sync ruff check .
	cd python && $(UV) run --no-sync ruff format --check .
	cd python && $(UV) run --no-sync pyright temporalio_streams_redis tests/conftest.py $(PYTHON_TESTS)
