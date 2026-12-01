"""
Day 3 - Incremental ETL Pipeline
Squad Python Specialization - Data Engineering

Run it twice in a row. The second run must change nothing.
"""
import csv
import json
import logging
import os
import tempfile
import time
from datetime import datetime
from pathlib import Path

WAREHOUSE_PATH = Path("data") / "transactions.csv"
BATCH_DIR = Path("incoming")
CHECKPOINT_PATH = Path("state") / "checkpoint.json"
LOG_PATH = Path("logs") / "etl.log"

KEY = "transaction_id"
COMPARED_FIELDS = ("customer_id", "merchant", "amount_kes", "status", "channel", "updated_at")
WAREHOUSE_FIELDS = (KEY, *COMPARED_FIELDS)  # CSV column order


def setup_logging(path: Path = LOG_PATH) -> logging.Logger:
    """Configure a logger that writes to both the console and a log file."""
    log = logging.getLogger("lipa_haraka.etl")
    log.setLevel(logging.INFO)
    log.propagate = False
    for handler in list(log.handlers):  # calling it again must not duplicate lines
        log.removeHandler(handler)
        handler.close()

    formatter = logging.Formatter("%(asctime)s %(levelname)-5s %(message)s", datefmt="%Y-%m-%d %H:%M:%S")

    path.parent.mkdir(parents=True, exist_ok=True)
    for handler in (logging.StreamHandler(), logging.FileHandler(path, mode="a", encoding="utf-8")):
        handler.setFormatter(formatter)
        log.addHandler(handler)

    return log

##############################################################################################


def load_existing(path: Path) -> dict[str, dict]:
    """Read existing transactions CSV into a dict keyed by transaction_id."""
    existing: dict[str, dict] = {}
    if not path.exists():
        return existing

    with path.open("r", encoding="utf-8", newline="") as f:
        reader = csv.DictReader(f)
        for row in reader:
            tx_id = (row.get("transaction_id") or "").strip()
            if not tx_id:
                continue
            existing[tx_id] = {
                "transaction_id": tx_id,
                "customer_id": (row.get("customer_id") or "").strip(),
                "merchant": (row.get("merchant") or "").strip(),
                "amount_kes": float(row["amount_kes"]),
                "status": (row.get("status") or "").strip(),
                "channel": (row.get("channel") or "").strip(),
                "updated_at": (row.get("updated_at") or "").strip(),
            }
    return existing

################################################################################################
logger = logging.getLogger("lipa_haraka.etl")

def load_batch(path: Path) -> tuple[str | None, list[dict]]:
    """Load a JSON batch file; log and skip if missing or malformed."""
    try:
        raw_text = path.read_text(encoding="utf-8")
        payload = json.loads(raw_text)
    except (OSError, json.JSONDecodeError) as exc:
        logger.warning("Skipping unreadable or malformed batch file %s: %s", path.name, exc)
        return None, []

    if not isinstance(payload, dict):
        logger.warning("Skipping batch %s: top-level JSON must be an object", path.name)
        return None, []

    batch_id = payload.get("batch_id")
    records = payload.get("transactions")

    if not isinstance(batch_id, str) or not batch_id.strip():
        logger.warning("Skipping batch %s: missing or invalid batch_id", path.name)
        return None, []

    if not isinstance(records, list):
        logger.warning("Skipping batch %s (%s): 'transactions' must be a list", path.name, batch_id)
        return None, []

    return batch_id.strip(), records

REQUIRED_TEXT_FIELDS = (KEY, "customer_id", "merchant", "status", "channel", "updated_at")


def _parse_ts(value: str) -> datetime | None:
    try:
        return datetime.fromisoformat(value)
    except (TypeError, ValueError):
        return None


def validate_record(record: dict) -> list[str]:
    """Return the reasons a batch record cannot be loaded (empty list means valid)."""
    if not isinstance(record, dict):
        return ["record is not a JSON object"]

    reasons: list[str] = []
    for field in REQUIRED_TEXT_FIELDS:
        value = record.get(field)
        if not isinstance(value, str) or not value.strip():
            reasons.append(f"{field} is missing or empty")

    amount = record.get("amount_kes")
    
    if isinstance(amount, bool) or not isinstance(amount, (int, float)):
        reasons.append(f"amount_kes must be a number, got {amount!r}")
    elif amount <= 0:
        reasons.append(f"amount_kes must be positive, got {amount}")

    updated_at = record.get("updated_at")
    if isinstance(updated_at, str) and updated_at.strip() and _parse_ts(updated_at.strip()) is None:
        reasons.append(f"updated_at is not an ISO-8601 timestamp: {updated_at!r}")

    return reasons


def _normalize(record: dict) -> dict:
    """Shape a valid batch record exactly like a row from load_existing."""
    return {
        KEY: record[KEY].strip(),
        "customer_id": record["customer_id"].strip(),
        "merchant": record["merchant"].strip(),
        "amount_kes": float(record["amount_kes"]),
        "status": record["status"].strip(),
        "channel": record["channel"].strip(),
        "updated_at": record["updated_at"].strip(),
    }


def _same(a: dict, b: dict) -> bool:
    return all(a.get(f) == b.get(f) for f in COMPARED_FIELDS)


def _is_newer(incoming: dict, current: dict) -> bool:
    """True if incoming is strictly newer. A stored row with an unreadable timestamp loses."""
    current_ts = _parse_ts(current.get("updated_at", ""))
    if current_ts is None:
        return True
    return _parse_ts(incoming["updated_at"]) > current_ts


def classify(existing: dict[str, dict], batch: list[dict]) -> dict[str, list[dict]]:
    """Return a dict of buckets: new, updated, duplicate, invalid."""
    buckets: dict[str, list[dict]] = {"new": [], "updated": [], "duplicate": [], "invalid": []}

    valid: list[dict] = []
    for index, record in enumerate(batch):
        reasons = validate_record(record)
        if reasons:
            record_id = record.get(KEY) if isinstance(record, dict) else None
            logger.warning("Invalid record %s: %s", record_id or index, "; ".join(reasons))
            buckets["invalid"].append(record)
        else:
            valid.append(_normalize(record))

    incoming_keys = {r[KEY] for r in valid}
    new_keys = incoming_keys - existing.keys()

    accepted: dict[str, dict] = {}  # latest accepted version per key, in first-seen order
    for record in valid:
        key = record[KEY]
        current = accepted.get(key) or existing.get(key)

        if current is None:
            accepted[key] = record
        elif _same(record, current):
            buckets["duplicate"].append(record)
        elif _is_newer(record, current):
            if key in accepted:  # superseded earlier copy from this same batch
                buckets["duplicate"].append(accepted[key])
            accepted[key] = record
        else:
            if record["updated_at"] == current["updated_at"]:
                logger.warning("Conflict on %s: same updated_at %s but different fields; keeping current",
                               key, record["updated_at"])
            buckets["duplicate"].append(record)

    for key, record in accepted.items():
        buckets["new" if key in new_keys else "updated"].append(record)

    return buckets

###################################UPSERT#######################################################################################
def upsert(existing: dict[str, dict], new: list[dict], updated: list[dict]) -> dict[str, dict]:
    """new rows are inserted, updated rows replaced, and everything else untouched."""
    merged = dict(existing)

    for record in new:
        key = record[KEY]
        if key in merged:
            raise ValueError(f"upsert: 'new' record {key} already exists in the warehouse")
        merged[key] = dict(record)

    for record in updated:
        key = record[KEY]
        if key not in existing:
            raise ValueError(f"upsert: 'updated' record {key} is not in the warehouse")
        merged[key] = dict(record)

    return merged

####################CHECKPOINTING#####################################################################################################
def read_checkpoint(path: Path = CHECKPOINT_PATH) -> dict:
    """Return the saved checkpoint, or a fresh one if none exists yet."""
    if not path.exists():
        return {"last_run_at": None, "processed_batches": [], "high_watermark": None, "row_count": 0}
    return json.loads(path.read_text(encoding="utf-8"))


def write_checkpoint(checkpoint: dict, path: Path = CHECKPOINT_PATH) -> None:
    """Persist the checkpoint so an interrupted run never leaves a half-written file."""
    path.parent.mkdir(parents=True, exist_ok=True)
    fd, tmp_name = tempfile.mkstemp(prefix=f".{path.name}.", suffix=".tmp", dir=path.parent)
    tmp_path = Path(tmp_name)
    try:
        with os.fdopen(fd, "w", encoding="utf-8") as f:
            json.dump(checkpoint, f, indent=2)
            f.write("\n")
            f.flush()
            os.fsync(f.fileno())
        os.replace(tmp_path, path)
    except BaseException:
        tmp_path.unlink(missing_ok=True)
        raise

##########################save warehouse#####################################################################################################
def save_warehouse(state: dict[str, dict], path: Path = WAREHOUSE_PATH) -> None:
    """Write the warehouse CSV atomically, so an interrupted run never leaves a half-written file."""
    path.parent.mkdir(parents=True, exist_ok=True)
    fd, tmp_name = tempfile.mkstemp(prefix=f".{path.name}.", suffix=".tmp", dir=path.parent)
    tmp_path = Path(tmp_name)
    try:
        with os.fdopen(fd, "w", encoding="utf-8", newline="") as f:
            writer = csv.DictWriter(f, fieldnames=WAREHOUSE_FIELDS, lineterminator="\n")
            writer.writeheader()
            for key in sorted(state):
                row = state[key]
                writer.writerow({
                    **{field: row.get(field, "") for field in WAREHOUSE_FIELDS},
                    "amount_kes": f"{float(row['amount_kes']):.2f}",
                })
            f.flush()
            os.fsync(f.fileno())
        os.replace(tmp_path, path)
    except BaseException:
        tmp_path.unlink(missing_ok=True)
        raise


def run() -> dict:
    """Process every batch not yet recorded in the checkpoint and return run statistics."""
    log = setup_logging()
    started = time.perf_counter()
    log.info("Run started")

    state = load_existing(WAREHOUSE_PATH)
    log.info("Existing rows loaded: %d", len(state))

    checkpoint = read_checkpoint()
    stats = {"new": 0, "updated": 0, "duplicate": 0, "invalid": 0, "batches_processed": 0, "batches_skipped": 0}

    for batch_path in sorted(BATCH_DIR.glob("*.json")):
        batch_id, batch = load_batch(batch_path)
        if batch_id is None:
            continue

        if batch_id in checkpoint["processed_batches"]:
            log.info("Batch %s already processed - skipping", batch_id)
            log.info("New: 0 | Updated: 0 | Duplicates: 0 | Invalid: 0")
            stats["batches_skipped"] += 1
            continue

        log.info("Batch %s: %d records read", batch_id, len(batch))
        buckets = classify(state, batch)
        log.info("New: %d | Updated: %d | Duplicates: %d | Invalid: %d",
                 len(buckets["new"]), len(buckets["updated"]),
                 len(buckets["duplicate"]), len(buckets["invalid"]))

        state = upsert(state, buckets["new"], buckets["updated"])

        # Data file first; the checkpoint is written only once the save has succeeded.
        save_warehouse(state)
        checkpoint = {
            "last_run_at": datetime.now().isoformat(timespec="seconds"),
            "processed_batches": checkpoint["processed_batches"] + [batch_id],
            "high_watermark": max((r["updated_at"] for r in state.values()), key=_parse_ts, default=None),
            "row_count": len(state),
        }
        write_checkpoint(checkpoint)

        for bucket in ("new", "updated", "duplicate", "invalid"):
            stats[bucket] += len(buckets[bucket])
        stats["batches_processed"] += 1

    log.info("Rows after load: %d", len(state))
    log.info("Run finished in %.2fs", time.perf_counter() - started)
    stats["rows"] = len(state)
    return stats


if __name__ == "__main__":
    run()
