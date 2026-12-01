"""
Checks for classify, upsert, save_warehouse and the checkpoint.

Run from the project root:
    python -m unittest -v test_incremental_etl

Every test works on temporary copies; data/transactions.csv is never modified.
"""
import logging
import shutil
import tempfile
import unittest
from pathlib import Path
from unittest import mock

import incremental_etl as etl

# The warehouse as shipped, before any run. Tests use this fixed copy instead of
# data/transactions.csv, which the pipeline changes every time it runs.
ORIGINAL_WAREHOUSE_CSV = """\
transaction_id,customer_id,merchant,amount_kes,status,channel,updated_at
MP-50001,CUST-201,Naivas Westlands,1450.00,COMPLETED,M-Pesa,2026-10-20T08:14:00
MP-50002,CUST-145,Java House Kimathi,820.00,COMPLETED,M-Pesa,2026-10-20T08:40:00
MP-50003,CUST-310,Quickmart Nyali,3275.50,COMPLETED,Card,2026-10-20T09:02:00
MP-50004,CUST-087,Kisumu Mega Hardware,12500.00,PENDING,M-Pesa,2026-10-20T09:31:00
MP-50005,CUST-412,Carrefour Junction,5640.00,COMPLETED,M-Pesa,2026-10-20T10:05:00
MP-50006,CUST-099,Shell Mombasa Rd,4000.00,COMPLETED,Card,2026-10-20T10:47:00
MP-50007,CUST-604,Chandarana Kileleshwa,2310.00,COMPLETED,M-Pesa,2026-10-20T11:20:00
MP-50008,CUST-518,Nakuru Agrovet,7800.00,PENDING,M-Pesa,2026-10-20T11:58:00
MP-50009,CUST-733,Text Book Centre,1990.00,COMPLETED,M-Pesa,2026-10-20T12:33:00
MP-50010,CUST-230,KPLC Prepaid,1000.00,COMPLETED,M-Pesa,2026-10-20T13:10:00
MP-50011,CUST-201,Uber Nairobi,640.00,COMPLETED,Card,2026-10-20T14:02:00
MP-50012,CUST-145,Naivas Mombasa,2875.00,FAILED,M-Pesa,2026-10-20T14:45:00
MP-50013,CUST-310,Safaricom Airtime,500.00,COMPLETED,M-Pesa,2026-10-20T15:19:00
MP-50014,CUST-087,Kisumu Fish Market,1320.00,COMPLETED,M-Pesa,2026-10-20T16:07:00
MP-50015,CUST-412,Goodlife Pharmacy,960.00,PENDING,Card,2026-10-20T16:51:00
MP-50016,CUST-099,Java House Kimathi,450.00,COMPLETED,M-Pesa,2026-10-20T17:26:00
MP-50017,CUST-604,Quickmart Nyali,3990.00,COMPLETED,M-Pesa,2026-10-20T18:03:00
MP-50018,CUST-518,Nairobi Water,2150.00,COMPLETED,M-Pesa,2026-10-20T18:44:00
MP-50019,CUST-733,Carrefour Junction,8725.25,COMPLETED,Card,2026-10-20T19:12:00
MP-50020,CUST-230,Naivas Westlands,615.00,COMPLETED,M-Pesa,2026-10-20T19:58:00
"""
_FIXTURE_DIR = Path(tempfile.mkdtemp())
WAREHOUSE = _FIXTURE_DIR / "transactions.csv"
WAREHOUSE.write_text(ORIGINAL_WAREHOUSE_CSV, encoding="utf-8", newline="")
BATCH = Path("incoming") / "batch_2026-10-21.json"


def setUpModule():
    # classify logs a warning per invalid record; hide them so the results are readable.
    logging.disable(logging.CRITICAL)


def tearDownModule():
    logging.disable(logging.NOTSET)
    shutil.rmtree(_FIXTURE_DIR, ignore_errors=True)


def keys(records):
    return [r.get("transaction_id") for r in records]


class ClassifyTests(unittest.TestCase):
    def setUp(self):
        self.existing = etl.load_existing(WAREHOUSE)
        _, self.batch = etl.load_batch(BATCH)
        self.buckets = etl.classify(self.existing, self.batch)

    def test_every_record_lands_in_exactly_one_bucket(self):
        self.assertEqual(sum(len(v) for v in self.buckets.values()), len(self.batch))

    def test_new(self):
        self.assertEqual(keys(self.buckets["new"]),
                         ["MP-50021", "MP-50022", "MP-50024", "MP-50025", "MP-50027", "MP-50028"])

    def test_updated(self):
        self.assertEqual(keys(self.buckets["updated"]), ["MP-50004", "MP-50008", "MP-50015"])

    def test_duplicates_include_exact_repeat_and_stale(self):
        self.assertEqual(sorted(keys(self.buckets["duplicate"])),
                         ["MP-50002", "MP-50012", "MP-50013", "MP-50019", "MP-50021"])

    def test_invalid(self):
        self.assertEqual(keys(self.buckets["invalid"]), ["MP-50023", None, "MP-50026"])

    def test_stale_record_is_not_an_update(self):
        self.assertNotIn("MP-50012", keys(self.buckets["updated"]))


class UpsertTests(unittest.TestCase):
    def setUp(self):
        self.existing = etl.load_existing(WAREHOUSE)
        _, batch = etl.load_batch(BATCH)
        b = etl.classify(self.existing, batch)
        self.merged = etl.upsert(self.existing, b["new"], b["updated"])

    def test_row_count(self):
        self.assertEqual(len(self.merged), 26)

    def test_existing_dict_not_mutated(self):
        self.assertEqual(len(self.existing), 20)
        self.assertEqual(self.existing["MP-50004"]["status"], "PENDING")

    def test_updated_rows_replaced(self):
        self.assertEqual(self.merged["MP-50004"]["status"], "COMPLETED")
        self.assertEqual(self.merged["MP-50015"]["amount_kes"], 1060.0)

    def test_everything_else_untouched(self):
        changed = sorted(k for k in self.existing if self.merged[k] != self.existing[k])
        self.assertEqual(changed, ["MP-50004", "MP-50008", "MP-50015"])

    def test_stale_record_did_not_overwrite(self):
        self.assertEqual(self.merged["MP-50012"]["status"], "FAILED")

    def test_rejects_new_record_that_already_exists(self):
        with self.assertRaises(ValueError):
            etl.upsert(self.existing, [self.existing["MP-50001"]], [])

    def test_rejects_update_for_unknown_key(self):
        ghost = dict(self.existing["MP-50001"], transaction_id="MP-99999")
        with self.assertRaises(ValueError):
            etl.upsert(self.existing, [], [ghost])


class SaveWarehouseTests(unittest.TestCase):
    def setUp(self):
        self.tmp = Path(tempfile.mkdtemp())
        self.out = self.tmp / "transactions.csv"
        shutil.copy(WAREHOUSE, self.out)

    def tearDown(self):
        shutil.rmtree(self.tmp)

    def test_saving_unchanged_state_is_byte_identical(self):
        etl.save_warehouse(etl.load_existing(self.out), self.out)
        self.assertEqual(self.out.read_bytes(), WAREHOUSE.read_bytes())

    def test_second_run_changes_nothing(self):
        _, batch = etl.load_batch(BATCH)
        for _ in range(2):
            existing = etl.load_existing(self.out)
            b = etl.classify(existing, batch)
            etl.save_warehouse(etl.upsert(existing, b["new"], b["updated"]), self.out)
            if _ == 0:
                after_first = self.out.read_bytes()
        self.assertEqual((len(b["new"]), len(b["updated"])), (0, 0))
        self.assertEqual(self.out.read_bytes(), after_first)

    def test_crash_mid_write_leaves_old_file_intact(self):
        before = self.out.read_bytes()
        with mock.patch.object(etl.os, "replace", side_effect=KeyboardInterrupt("crash")):
            with self.assertRaises(KeyboardInterrupt):
                etl.save_warehouse({}, self.out)  # would have emptied the warehouse
        self.assertEqual(self.out.read_bytes(), before)
        self.assertEqual([p.name for p in self.tmp.iterdir()], ["transactions.csv"])


class CheckpointTests(unittest.TestCase):
    def setUp(self):
        self.tmp = Path(tempfile.mkdtemp())
        self.cp = self.tmp / "checkpoint.json"

    def tearDown(self):
        shutil.rmtree(self.tmp)

    def test_missing_file_gives_fresh_checkpoint(self):
        self.assertEqual(etl.read_checkpoint(self.cp), {
            "last_run_at": None, "processed_batches": [], "high_watermark": None, "row_count": 0})

    def test_write_then_read_round_trip(self):
        cp = {"last_run_at": "2026-12-01T21:40:12", "processed_batches": ["BATCH-2026-10-21-01"],
              "high_watermark": "2026-10-21T11:05:00", "row_count": 26}
        etl.write_checkpoint(cp, self.cp)
        self.assertEqual(etl.read_checkpoint(self.cp), cp)

    def test_crash_while_writing_checkpoint_keeps_old_one(self):
        etl.write_checkpoint({"last_run_at": None, "processed_batches": ["B1"],
                              "high_watermark": None, "row_count": 0}, self.cp)
        before = self.cp.read_bytes()
        with mock.patch.object(etl.os, "replace", side_effect=KeyboardInterrupt("crash")):
            with self.assertRaises(KeyboardInterrupt):
                etl.write_checkpoint({"processed_batches": []}, self.cp)
        self.assertEqual(self.cp.read_bytes(), before)
        self.assertEqual([p.name for p in self.tmp.iterdir()], ["checkpoint.json"])

if __name__ == "__main__":
    unittest.main()
