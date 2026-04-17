# Contributing to AtomicAttributeGraph

## Development setup

```bash
git clone https://github.com/pradhan-is/atomic-attribute-graph.git
cd atomic-attribute-graph
pip install -e ".[dev,dbt]"
```

## Standards

- **Python**: `ruff` for linting, `mypy` for type checking, `pytest` for tests.
- **SQL**: SQLFluff dialect `databricks`. Run `make format` before committing.
- **dbt**: all models must have a `schema.yml` entry with column descriptions and at least `not_null` tests on primary keys.

## Adding a new source

1. Create `src/aag/ingestion/<source>.py` extending `BaseExtractor`.
2. Implement `extract_raw_changes()` and `normalise()`.
3. Add rows to `dbt/seeds/attribute_name_registry.csv` and `source_priority.csv`.
4. Add a `@dlt.view(name="staging_<source>")` in `databricks/dlt/aag_pipeline.py`.
5. Union the new view into `staging_field_events_raw`.
6. Add unit tests in `tests/`.

## Adding a new Gold model

1. Create `dbt/models/gold/<model>.sql`.
2. Add schema entry in `dbt/models/gold/schema.yml` with column contracts and tests.
3. If the model replaces an existing one with breaking changes, create a new dbt version (`v: N`) and set a deprecation date on the old version.

## Pull request checklist

- [ ] `make lint` passes
- [ ] `make test` passes
- [ ] New SQL models have schema.yml entries
- [ ] Seed CSVs updated if new source added
- [ ] README updated if architecture changes
