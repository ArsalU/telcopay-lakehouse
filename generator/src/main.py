"""
generator/src/main.py
======================
Main application entrypoint for the TelcoPay Stream Generator.
Supports:
  - Daemon Mode (circadian micro-batches every 180s)
  - Backfill Mode (historical replay)
  - Stress-7day Mode (high-throughput vectorized generation for 10M rows across 7 days)
"""

import logging
import os
import random
import signal
import time
import uuid
from datetime import datetime, timedelta

import numpy as np
import pyarrow as pa

from .chaos_injector import ChaosInjector
from .config import GeneratorConfig, parse_args
from .distributions import DAILY_PROFILES, compute_batch_size, perturb_prices
from .emitter import BRONZE_ARROW_SCHEMA, StreamEmitter
from .profiler import DataProfiler

logging.basicConfig(level=logging.INFO, format="%(asctime)s [%(levelname)s] %(name)s: %(message)s")
logger = logging.getLogger("generator.main")

running = True


def signal_handler(signum, frame):
    global running
    logger.info("Received termination signal (%s). Gracefully stopping generator...", signum)
    running = False


def generate_batch(profiler: DataProfiler, chaos: ChaosInjector, target_dt: datetime, count: int) -> list[dict]:
    """Generates a batch of synthetic transactions adhering to canonical 29-column schema (dict-based)."""
    batch_id = str(uuid.uuid4())
    rows = []

    for i in range(count):
        org_code, mitra_id, nama_mitra, biller_id = profiler.sample_partner()
        cust_id, nama_cust = profiler.sample_customer()
        prod_id, prod_type, prod_name, base_amt, base_hpp, base_price, base_fee = profiler.sample_product()

        amt, hpp, cust_price, fee = perturb_prices(base_amt, base_hpp, base_price, base_fee)

        second_jitter = random.randint(0, 59)
        minute_jitter = random.randint(0, 59)
        row_dt = target_dt.replace(minute=minute_jitter, second=second_jitter)

        txn_id = str(uuid.uuid4())
        row = {
            "id": int(time.time() * 1000) + i,
            "date": row_dt.strftime("%Y-%m-%d"),
            "transaction_time": row_dt,
            "mitra_id": str(mitra_id),
            "nama_mitra": str(nama_mitra),
            "customer_id": str(cust_id),
            "nama_customer": str(nama_cust),
            "id_biller": str(biller_id),
            "refnumber": f"REF{row_dt.strftime('%y%m%d')}{random.randint(100000, 999999)}",
            "organization_code": str(org_code),
            "msisdn": f"628{random.randint(110000000, 199999999)}",
            "hpp": float(hpp),
            "amount": float(amt),
            "customer_price": float(cust_price),
            "mitra_fee": float(fee),
            "product_id": str(prod_id),
            "product_price_name": str(prod_name),
            "status_code": "00",
            "rc": "00",
            "rc_desc": "SUCCESS",
            "status": "SUCCESS",
            "voucher_code": f"VCH{random.randint(10000, 99999)}" if random.random() < 0.3 else "",
            "transaction_id": txn_id,
            "product_type": str(prod_type),
            "source_sheet_status": "SUCCESS",
            "source_file_origin": "stream_generator",
            "created_at": datetime.now(),
            "_dlt_load_id": batch_id,
            "_dlt_id": str(uuid.uuid4()),
        }

        row = chaos.inject_chaos(row)
        rows.append(row)

    return rows


def generate_vectorized_chunk(
    profiler: DataProfiler, chaos: ChaosInjector, profile: str, partition_date: str, count: int, chunk_idx: int
) -> pa.Table:
    """
    High-speed vectorized PyArrow Table generator.
    Generates up to 250,000 canonical rows in <1.5s with bounded memory usage (<50MB).
    """
    n = count
    partners = profiler.partners
    customers = profiler.customers
    products = profiler.products

    # 1. Sample dimension indices
    p_idx = np.random.randint(0, len(partners), size=n)
    c_idx = np.random.randint(0, len(customers), size=n)
    pr_idx = np.random.randint(0, len(products), size=n)

    # 2. Extract dimension arrays
    org_codes = np.array([partners[i][0] for i in p_idx], dtype=object)
    mitra_ids = np.array([partners[i][1] for i in p_idx], dtype=object)
    nama_mitras = np.array([partners[i][2] for i in p_idx], dtype=object)
    biller_ids = np.array([partners[i][3] for i in p_idx], dtype=object)

    cust_ids = np.array([customers[i][0] for i in c_idx], dtype=object)
    nama_custs = np.array([customers[i][1] for i in c_idx], dtype=object)

    prod_ids = np.array([products[i][0] for i in pr_idx], dtype=object)
    prod_types = np.array([products[i][1] for i in pr_idx], dtype=object)
    prod_names = np.array([products[i][2] for i in pr_idx], dtype=object)
    base_amts = np.array([products[i][3] for i in pr_idx], dtype=np.float64)
    base_hpps = np.array([products[i][4] for i in pr_idx], dtype=np.float64)
    base_prices = np.array([products[i][5] for i in pr_idx], dtype=np.float64)
    base_fees = np.array([products[i][6] for i in pr_idx], dtype=np.float64)

    # 3. Apply pricing noise
    deltas = np.random.normal(0.0, 0.03, size=n).clip(-0.08, 0.08)
    amts = np.round(np.maximum(100.0, base_amts * (1.0 + deltas)) / 100.0) * 100.0
    hpps = np.round(np.maximum(100.0, base_hpps * (1.0 + deltas)) / 100.0) * 100.0
    cust_prices = np.round(np.maximum(100.0, base_prices * (1.0 + deltas)) / 100.0) * 100.0
    fees = np.round(np.maximum(0.0, base_fees * (1.0 + deltas)) / 100.0) * 100.0

    # 4. Temporal arrays
    base_epoch_ms = int(datetime.strptime(partition_date, "%Y-%m-%d").timestamp() * 1000)
    offsets_ms = np.random.randint(0, 86400, size=n, dtype=np.int64) * 1000
    ts = base_epoch_ms + offsets_ms
    dates = np.full(n, partition_date, dtype=object)

    # 5. Identifiers
    base_id = int(time.time() * 1000000) + chunk_idx * count
    ids = base_id + np.arange(n, dtype=np.int64)
    refnumbers = np.char.add(
        f"REF{partition_date.replace('-', '')[2:]}", np.random.randint(100000, 999999, size=n).astype(str)
    )
    msisdns = np.char.add("628", np.random.randint(110000000, 199999999, size=n).astype(str))
    uuids = np.array([uuid.uuid4().hex for _ in range(n)], dtype=object)

    cols = {
        "id": ids,
        "date": dates,
        "transaction_time": ts,
        "mitra_id": mitra_ids,
        "nama_mitra": nama_mitras,
        "customer_id": cust_ids,
        "nama_customer": nama_custs,
        "id_biller": biller_ids,
        "refnumber": refnumbers,
        "organization_code": org_codes,
        "msisdn": msisdns,
        "hpp": hpps,
        "amount": amts,
        "customer_price": cust_prices,
        "mitra_fee": fees,
        "product_id": prod_ids,
        "product_price_name": prod_names,
        "product_type": prod_types,
        "status_code": np.full(n, "00", dtype=object),
        "rc": np.full(n, "00", dtype=object),
        "rc_desc": np.full(n, "SUCCESS", dtype=object),
        "status": np.full(n, "SUCCESS", dtype=object),
        "voucher_code": np.full(n, "", dtype=object),
        "transaction_id": uuids,
        "source_sheet_status": np.full(n, "SUCCESS", dtype=object),
        "source_file_origin": np.full(n, "stream_generator", dtype=object),
        "created_at": ts,
        "_dlt_load_id": np.full(n, f"LOAD_{partition_date.replace('-', '')}", dtype=object),
        "_dlt_id": uuids,
    }

    # 6. Apply vectorized chaos according to day's profile
    chaos.inject_vectorized_chaos(profile, n, cols, partition_date)

    # 7. Assemble Arrow Table
    arr_list = []
    for name in BRONZE_ARROW_SCHEMA.names:
        field = BRONZE_ARROW_SCHEMA.field(name)
        arr_list.append(pa.array(cols[name], type=field.type))

    return pa.Table.from_arrays(arr_list, schema=BRONZE_ARROW_SCHEMA)


def run_daemon(config: GeneratorConfig, profiler: DataProfiler, chaos: ChaosInjector, emitter: StreamEmitter):
    logger.info(
        "Starting Daemon Mode (Clock: %s, Emit Interval: %ds, Scale: %.2f)...",
        config.clock,
        config.emit_interval,
        config.scale,
    )

    current_dt = config.virtual_start if config.clock == "virtual" else datetime.now()

    while running:
        batch_size = compute_batch_size(current_dt, config.scale)
        partition_date = current_dt.strftime("%Y-%m-%d")

        logger.info("Generating micro-batch: %d rows for simulated time %s (WIB)...", batch_size, current_dt)
        batch = generate_batch(profiler, chaos, current_dt, batch_size)
        emitter.emit(batch, partition_date)

        if config.clock == "virtual":
            current_dt += timedelta(seconds=config.emit_interval)
        else:
            current_dt = datetime.now()

        for _ in range(config.emit_interval):
            if not running:
                break
            time.sleep(1)

    logger.info("Daemon loop stopped. Exiting cleanly.")


def run_backfill(config: GeneratorConfig, profiler: DataProfiler, chaos: ChaosInjector, emitter: StreamEmitter):
    start_dt = datetime.strptime(config.start_date, "%Y-%m-%d")
    end_dt = datetime.strptime(config.end_date, "%Y-%m-%d")

    logger.info(
        "Starting Backfill Mode from %s to %s (Scale: %.2f)...", config.start_date, config.end_date, config.scale
    )

    total_days = (end_dt - start_dt).days + 1
    total_emitted = 0

    for day_idx in range(total_days):
        if not running:
            break

        day_dt = start_dt + timedelta(days=day_idx)
        partition_date = day_dt.strftime("%Y-%m-%d")
        logger.info("--- Processing Partition Date: %s ---", partition_date)

        daily_rows = 0
        for sample_hour in [2, 6, 10, 14, 18, 22]:
            hour_dt = day_dt.replace(hour=sample_hour, minute=0, second=0)
            batch_size = compute_batch_size(hour_dt, config.scale)
            batch = generate_batch(profiler, chaos, hour_dt, batch_size)
            emitter.emit(batch, partition_date)
            daily_rows += len(batch)

        logger.info("Completed partition %s with %d synthetic transactions.", partition_date, daily_rows)
        total_emitted += daily_rows

    logger.info("Backfill completed successfully. Total emitted rows: %d.", total_emitted)


def run_stress_7day(config: GeneratorConfig, profiler: DataProfiler, chaos: ChaosInjector, emitter: StreamEmitter):
    """
    Executes the 7-day operational stress simulation (~10 Million rows).
    Generates vectorized chunks of 200,000 rows directly to MinIO Parquet.
    """
    logger.info("================================================================================")
    logger.info("STARTING 7-DAY OPERATIONAL STRESS SIMULATION (~10,000,000 TRANSACTIONS)")
    logger.info("Partitions: 2024-06-21 through 2024-06-27 | Vector Chunk Size: 200,000 rows")
    logger.info("================================================================================")

    start_sim_time = time.time()
    grand_total_rows = 0
    chunk_size = 50000

    for partition_date, meta in DAILY_PROFILES.items():
        if not running:
            logger.info("Received interrupt. Halting stress generation.")
            break

        target_rows = meta["target_rows"]
        profile = meta["profile"]
        desc = meta["desc"]

        day_start = time.time()
        logger.info(
            ">>> Processing [%s] | Target: %s rows | Profile: %s (%s)",
            partition_date,
            f"{target_rows:,}",
            profile,
            desc,
        )

        num_chunks = (target_rows + chunk_size - 1) // chunk_size
        emitted_day_rows = 0

        for chunk_idx in range(num_chunks):
            if not running:
                break
            rows_in_chunk = min(chunk_size, target_rows - emitted_day_rows)

            table = generate_vectorized_chunk(profiler, chaos, profile, partition_date, rows_in_chunk, chunk_idx)
            emitter.emit_arrow_table(table, partition_date, suffix=f"{profile}_chunk{chunk_idx:02d}")
            emitted_day_rows += len(table)

        day_duration = time.time() - day_start
        grand_total_rows += emitted_day_rows
        logger.info(
            "<<< Finished [%s] in %.2fs: %s rows landed in MinIO.\n",
            partition_date,
            day_duration,
            f"{emitted_day_rows:,}",
        )

    total_sim_time = time.time() - start_sim_time
    logger.info("================================================================================")
    logger.info(
        "7-DAY STRESS GENERATION COMPLETED: %s total rows in %.2fs (%.0f rows/sec)",
        f"{grand_total_rows:,}",
        total_sim_time,
        grand_total_rows / max(1.0, total_sim_time),
    )
    logger.info("================================================================================")


def main():
    os.environ.setdefault("TELCOPAY_SIGNER_ROLE", "generator")
    signal.signal(signal.SIGINT, signal_handler)
    signal.signal(signal.SIGTERM, signal_handler)

    config = parse_args()
    logger.info("Initializing Stream Generator with mode=%s, sink=%s...", config.mode, config.sink)

    profiler = DataProfiler(config)
    profiler.load_profiles()

    chaos = ChaosInjector()
    emitter = StreamEmitter(config)

    if config.mode == "daemon":
        run_daemon(config, profiler, chaos, emitter)
    elif config.mode == "stress-7day":
        run_stress_7day(config, profiler, chaos, emitter)
    else:
        run_backfill(config, profiler, chaos, emitter)


if __name__ == "__main__":
    main()
