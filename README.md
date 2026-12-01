# Day 3 - Incremental ETL Pipeline

Loads new JSON transaction batches from `incoming/` into the CSV warehouse at
`data/transactions.csv`, upserting by `transaction_id`. Running it twice in a
row must change nothing.

## Layout

```
day3-incremental-etl/
├── incremental_etl.py              # the pipeline
├── data/transactions.csv           # warehouse (one row per transaction_id)
├── incoming/batch_2026-10-21.json  # batch files to process
├── state/checkpoint.json           # processed batches + high watermark
├── logs/etl.log                    # one block of log lines per run
├── requirements.txt
└── README.md
```

## Run

From the project root (paths are relative):

```bash
python incremental_etl.py
```

## How a batch is classified

`classify(existing, batch)` puts every incoming record into exactly one of four
buckets, keyed on `transaction_id`:

| Bucket      | Rule |
|-------------|------|
| `invalid`   | Fails `validate_record`: a missing or empty `transaction_id` or other text field, `amount_kes` that is not a number (e.g. `"3,450.00"`) or not positive, or an `updated_at` that is not ISO-8601. |
| `new`       | The key is not in the warehouse (`incoming_keys - existing.keys()`). |
| `updated`   | The key exists, at least one compared field differs, **and** the record's `updated_at` is strictly newer than the stored one. |
| `duplicate` | The key exists and every compared field is identical, **or** the record is stale (see below). |

Records are compared against the *current* version of a key. That is the
warehouse row, or the version already accepted earlier in the same batch, so a
key repeated inside one batch is caught as well: `MP-50021` appears twice in
`batch_2026-10-21.json`, and the second copy is a duplicate.

### Stale records: older but different → `duplicate`

Example: the batch contains `MP-50012` as `COMPLETED` at `2026-10-20T13:00`,
but the warehouse already holds `FAILED` at `2026-10-20T14:45`. The incoming
record differs, but it is older, so it must not overwrite the row.

It goes in **`duplicate`**, not `updated` or `invalid`, for these reasons:

- **It isn't an update.** Last-write-wins by `updated_at` means the warehouse
  already holds a later state of this transaction. Applying the record would
  move the data backwards in time.
- **It isn't invalid.** The record is well-formed and passes every validation
  rule. It is a late or out-of-order delivery of a version we have already
  moved past. Gateways that deliver at least once do this routinely. `invalid`
  is reserved for data-quality problems that someone needs to fix at the
  source. If stale records were counted there, that signal would be noisy.
- **It behaves like a duplicate.** The information it carries has already been
  taken into account (and superseded), so loading it changes nothing. That is
  the same outcome as an exact duplicate, and it keeps reruns idempotent.

Stale records are counted in the `Duplicates` total in the run log; no
separate line is logged for them. If the timestamps are *equal* but the fields
differ, there's no way to tell which version is right. The stored row
is kept, the record goes to `duplicate`, and a WARNING is logged so the
conflict can be investigated.

For `batch_2026-10-21.json` against the shipped warehouse, the result is
6 new, 3 updated, 5 duplicate (3 exact, 1 in-batch repeat, 1 stale), and
3 invalid.

## Idempotent re-runs

Running the pipeline again must never change the data. The terminal outputs
below were captured from real runs against the shipped `data/transactions.csv`
and `incoming/batch_2026-10-21.json`.

### First run: the batch is loaded

```text
$ python incremental_etl.py
2026-12-01 21:56:52 INFO  Run started
2026-12-01 21:56:52 INFO  Existing rows loaded: 20
2026-12-01 21:56:52 INFO  Batch BATCH-2026-10-21-01: 17 records read
2026-12-01 21:56:52 WARNING Invalid record MP-50023: amount_kes must be a number, got '3,450.00'
2026-12-01 21:56:52 WARNING Invalid record 9: transaction_id is missing or empty
2026-12-01 21:56:52 WARNING Invalid record MP-50026: amount_kes must be positive, got -350.0
2026-12-01 21:56:52 INFO  New: 6 | Updated: 3 | Duplicates: 5 | Invalid: 3
2026-12-01 21:56:52 INFO  Rows after load: 26
2026-12-01 21:56:52 INFO  Run finished in 0.01s
```

The warehouse goes from 20 to 26 rows, and the checkpoint records the batch:

```json
{
  "last_run_at": "2026-12-01T21:56:52",
  "processed_batches": [
    "BATCH-2026-10-21-01"
  ],
  "high_watermark": "2026-10-21T11:05:00",
  "row_count": 26
}
```

### Second run: nothing changes

```text
$ python incremental_etl.py
2026-12-01 21:56:57 INFO  Run started
2026-12-01 21:56:57 INFO  Existing rows loaded: 26
2026-12-01 21:56:57 INFO  Batch BATCH-2026-10-21-01 already processed - skipping
2026-12-01 21:56:57 INFO  New: 0 | Updated: 0 | Duplicates: 0 | Invalid: 0
2026-12-01 21:56:57 INFO  Rows after load: 26
2026-12-01 21:56:57 INFO  Run finished in 0.00s
```

The batch id is already in `processed_batches`, so the batch is skipped. The
second run reports 0 new and 0 updated records and leaves the row count at 26.
Nothing is written to `data/transactions.csv` or `state/checkpoint.json`;
both files are byte-for-byte identical to how the first run left them:

```text
$ md5sum data/transactions.csv   # after run 1 and after run 2
6778b1dedf57675fa06c753c71598c98  data/transactions.csv
```

### Checkpoint deleted: the data is still correct

```text
$ rm state/checkpoint.json
$ python incremental_etl.py
2026-12-01 21:56:57 INFO  Run started
2026-12-01 21:56:57 INFO  Existing rows loaded: 26
2026-12-01 21:56:57 INFO  Batch BATCH-2026-10-21-01: 17 records read
2026-12-01 21:56:57 WARNING Invalid record MP-50023: amount_kes must be a number, got '3,450.00'
2026-12-01 21:56:57 WARNING Invalid record 9: transaction_id is missing or empty
2026-12-01 21:56:57 WARNING Invalid record MP-50026: amount_kes must be positive, got -350.0
2026-12-01 21:56:57 INFO  New: 0 | Updated: 0 | Duplicates: 14 | Invalid: 3
2026-12-01 21:56:57 INFO  Rows after load: 26
2026-12-01 21:56:57 INFO  Run finished in 0.01s
```

Without a checkpoint the pipeline doesn't know the batch was done, so it
processes it again. Every valid record now matches what is already in the
warehouse, so all 14 valid records classify as duplicates: 0 new and 0 updated. The
3 invalid records are rejected again. The warehouse still has 26 rows and is
byte-for-byte identical to the file after the first run:

```text
$ md5sum data/transactions.csv   # after deleting the checkpoint and re-running
6778b1dedf57675fa06c753c71598c98  data/transactions.csv
```

The checkpoint is rebuilt with the same `processed_batches`, `high_watermark`
and `row_count`; only `last_run_at` differs.

The checkpoint only saves work: it lets a later run skip batches it has
already done. Correctness comes from the upsert. Records are matched by
`transaction_id`, identical records are duplicates, and only strictly newer
records replace a stored row. That is why loading a batch twice gives the
same result as loading it once.
