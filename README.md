# PostgreSQL Random CRUD Generator

A continuously running PostgreSQL workload generator that connects to PostgreSQL databases concurrently, creates randomly named tables with dynamically generated columns and data types, and performs random INSERT, SELECT, UPDATE, and DELETE operations at configurable intervals between 100ms and 1000ms. Designed for database workload simulation, performance testing, replication testing, and CDC pipeline validation.

Currently configured for two PostgreSQL databases. To add more databases, add their connection configurations to the `DATABASES` list in `src/postgres_random_crud/main.py`. Each database gets its own independent worker thread.

## Run

```bash
uv run postgres-random-crud
```

## Stop
The application runs continuously with no automatic stop or time limit. It must be stopped manually by pressing `CTRL+C`.
