.PHONY: install
install: ## Install the uv environment.
	@echo "🚀 Creating virtual environment using uv"
	@uv sync

.PHONY: check
check: ## Run code quality tools.
	@echo "🚀 Checking uv lock file consistency with 'pyproject.toml': Running uv lock --check"
	@uv lock --locked
	@echo "🚀 Linting code: Running pre-commit"
	@uv run pre-commit run -a
	@echo "🚀 Static type checking: Running mypy"
	@uv run mypy .
	@echo "🚀 Checking for dependency issues: Running deptry"
	@uv run deptry .

.PHONY: audit
audit: ## Check the locked dependencies for known vulnerabilities, with PySpark 3.5 and 4.
	@echo "🚀 Checking dependencies for known vulnerabilities: Running pip-audit"
	@mkdir -p .audit
	@uv export --quiet --locked --no-emit-project --all-groups --no-group spark4 --output-file .audit/spark3.txt
	@uv export --quiet --locked --no-emit-project --all-groups --no-group spark3 --output-file .audit/spark4.txt
	@uv tool run --from 'pip-audit>=2.9,<3' pip-audit --strict --disable-pip --require-hashes -r .audit/spark3.txt
	@uv tool run --from 'pip-audit>=2.9,<3' pip-audit --strict --disable-pip --require-hashes -r .audit/spark4.txt

.PHONY: test
test: ## Test the code with pytest.
	@echo "🚀 Testing code: Running pytest"
	@uv run pytest -n auto --maxprocesses 4 --dist worksteal --cov --cov-config=pyproject.toml --cov-report=xml $(PYTEST_ARGS)

.PHONY: test-spark4
test-spark4: ## Test the code with PySpark 4, in an environment of its own.
	@echo "🚀 Testing code on PySpark 4: Running pytest"
	@UV_PROJECT_ENVIRONMENT=.venv-spark4 uv run --no-group spark3 --group spark4 pytest -n auto --maxprocesses 4 --dist worksteal $(PYTEST_ARGS)

CONNECT = SPARK_TESTING=1 LOADX_TEST_REMOTE="local[1]"
CONNECT_TESTS = pytest -n auto --maxprocesses 4 --dist worksteal tests/test_pipeline_sql.py

.PHONY: test-connect
test-connect: ## Test generated SQL on a local Spark Connect server, as used by Databricks serverless.
	@echo "🚀 Testing code on Spark Connect: Running pytest"
	@$(CONNECT) UV_PROJECT_ENVIRONMENT=.venv-spark4 uv run --no-group spark3 --group spark4 --with "pyspark[connect]>=4" --with "pandas<3" $(CONNECT_TESTS) tests/test_generate_sql.py tests/test_sql_files.py

.PHONY: test-connect-spark3
test-connect-spark3: ## The same with PySpark 3.5, which needs Java 17.
	@# Without test_generate_sql.py: SPARK_TESTING turns on an optimizer check that Spark 3.5 itself fails there.
	@echo "🚀 Testing code on Spark Connect 3.5: Running pytest"
	@$(CONNECT) uv run --isolated --python 3.11 --with "pyspark[connect]<4" --with "pandas<3" --with "numpy<2" --with "pyarrow<18" --with setuptools $(CONNECT_TESTS)

.PHONY: build
build: clean-build ## Build wheel and sdist files using uv.
	@echo "🚀 Creating wheel and sdist files"
	@uv build

.PHONY: clean-build
clean-build: ## clean build artifacts
	@rm -rf dist

.PHONY: build-check
build-check: build ## Build and validate distributions without uploading.
	@echo "🚀 Validating wheel and sdist metadata"
	@uv tool run --from 'twine>=7,<8' twine check --strict dist/*

.PHONY: publish
publish: build-check ## Build, validate, and publish to PyPI using UV_PUBLISH_TOKEN.
	@echo "🚀 Publishing."
	@uv publish

.PHONY: build-and-publish
build-and-publish: publish ## Alias for publish (build, validate, then upload).

.PHONY: docs-test
docs-test: ## Test if documentation can be built without warnings or errors.
	@uv run --group docs mkdocs build -s

.PHONY: docs
docs: ## Build and serve the documentation.
	@uv run --group docs mkdocs serve

.PHONY: docs-font
docs-font: ## Rebuild the documentation font from its drawing script.
	@uv run --script scripts/build_docs_font.py

.PHONY: help
help: ## Show help for the commands.
	@grep -E '^[a-zA-Z_-]+:.*?## .*$$' $(MAKEFILE_LIST) | awk 'BEGIN {FS = ":.*?## "}; {printf "\033[36m%-20s\033[0m %s\n", $$1, $$2}'

.DEFAULT_GOAL := help
