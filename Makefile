.PHONY: install lint test dbt-compile dbt-test dbt-run clean

install:
	pip install -e ".[dev,dbt]"

lint:
	ruff check src/ tests/
	mypy src/aag/
	sqlfluff lint dbt/models/ databricks/

format:
	ruff format src/ tests/
	sqlfluff fix dbt/models/ databricks/

test:
	pytest tests/ -v

dbt-compile:
	cd dbt && dbt compile

dbt-test:
	cd dbt && dbt test --select silver gold

dbt-run:
	cd dbt && dbt run --select silver gold

dbt-seed:
	cd dbt && dbt seed

dbt-docs:
	cd dbt && dbt docs generate && dbt docs serve

clean:
	find . -type d -name __pycache__ -exec rm -rf {} +
	find . -type d -name .pytest_cache -exec rm -rf {} +
	rm -rf dbt/target dbt/logs htmlcov .coverage
