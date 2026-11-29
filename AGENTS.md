# AGENTS.md — Grid Risk Engine (MongoDB)

## Project Overview
Build a real-world power grid telemetry ingestion, aggregation, and risk assessment system backed by MongoDB for a Big Data Tools project.

## Tech Stack & Standards
- Language: Python 3.11+ with type hints, `pydantic` for config/validation, and `pymongo` (plus `kafka-python` or `confluent-kafka` only if streaming module is enabled).
- Database: MongoDB (Time Series collections for telemetry, standard collections for topology, risk snapshots, and incidents).
- UI (optional): Streamlit dashboard for control-room monitoring.
- Code style: Modular packages (`src/db/`, `src/ingest/`, `src/risk/`, `src/alerts/`, `src/ui/`, `scripts/benchmarks/`). No hardcoded credentials—use `.env` and `.env.example`.
- Verification: Every script/module must include runnable CLI flags (`--help`), clear structured logging, and unit/integration tests where applicable.

## Guardrails
- Never write plain-text secrets or connection strings into code.
- Use idempotent upserts (`$merge` or `ReplaceOne(..., upsert=True)`) so re-running pipelines or simulators does not corrupt risk snapshots.
- Output an implementation plan and verify execution/tests before finishing a task.
