# TelcoPay Stream Generator, Simulators & Chaos Toolkit

The `generator/` package supplies deterministic synthetic data across all five clearing sources so you can test local workflows, stress benchmarks, SCD Type 2 price shifts, and fault-detection pipelines without external bank or carrier credentials.

---

## 1. Directory Overview

- `generator/src/`: High-throughput transaction generator (`main.py`, `config.py`, `distributions.py`, `emitter.py`, `profiler.py`, `chaos_injector.py`) supporting dict micro-batches and vectorized PyArrow chunks (up to 250,000 rows per chunk).
- `generator/simulators/`: Standalone simulators for the upstream systems:
  - `master_api_service.py`: FastAPI Master Data & SCD2 service (`:8001`).
  - `biller_simulator.py`: `CoreTelco` carrier SFTP settlement CSV generator.
  - `bank_simulator.py`: Corporate bank CSV generator (`BNV` Indonesian format and `FCSB` English format).
  - `voucherhub_simulator.py`: Secondary reseller `VoucherHub` CSV drop simulator.
- `generator/corruptor/`: Deterministic 27-scenario fault injector and matrix oracle (`fault_catalog.py`, `corruptor.py`, `expected_outcomes.yaml`, `generate_matrix.py`) documented in [docs/dirt_matrix.md](../docs/dirt_matrix.md).

---

## 2. Running the Unified Seeder vs Standalone Streamers

For full multi-source end-to-end testing (including the PostgreSQL double-entry ledger), use the repository seeder or the NRT ODS stream worker from the repository root:

```bash
# Unified 5-source + Double-Entry Ledger seeder
python scripts/seed_multi_source.py --days 3 --rows-per-day 500 --anomaly-mode NONE

# Standalone NRT Hot ODS micro-batch stream worker (into ods.rt_events_hot)
python scripts/stream_ods_worker.py --interval 2 --duration 60

# One-click interactive menu (quickstart, stress, chaos injection, quarantine heal)
python run.py
```

### Direct Generator CLI (`generator/src/main.py`)

When running the standalone PyArrow/S3/Postgres stream generator (`python -m generator.src.main`):

| Flag | Choices / Default | Purpose |
| :--- | :--- | :--- |
| `--mode` | `daemon`, `backfill`, `stress-7day` (default: `daemon`) | Continuous micro-batch daemon, historical replay, or vectorized high-throughput load. |
| `--sink` | `s3`, `postgres` (default: `s3`) | Write Parquet batches to MinIO/S3 or rows to PostgreSQL OLTP. |
| `--clock` | `virtual`, `wallclock` (default: `virtual`) | Run synthetic virtual timeline or current wall-clock timestamps. |
| `--emit-interval` | Integer seconds (default: `180`) | Wait interval between batches in `daemon` mode. |
| `--scale` | Float multiplier (default: `1.0`) | Multiplier applied to generated row counts. |

All generator configuration flags can also be supplied via `.env` environment variables (`MODE`, `SINK`, `CLOCK_MODE`, `EMIT_INTERVAL_SECONDS`, `SCALE`).
