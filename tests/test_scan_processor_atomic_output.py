import csv
import tempfile
import unittest
from pathlib import Path
from unittest.mock import patch

import scan_processor


FIELDS = ["address", "dns_name", "status", "tags", "tenant", "VRF", "scantime"]


class ScanProcessorAtomicOutputTests(unittest.TestCase):
    def make_results_dir(self, root):
        results_dir = root / "prefix-results"
        results_dir.mkdir()
        scan_file = results_dir / "nmap_results_2026-12-20_12-00-00.csv"
        with scan_file.open("w", newline="", encoding="utf-8") as file:
            writer = csv.DictWriter(file, fieldnames=FIELDS)
            writer.writeheader()
            writer.writerow({
                "address": "192.0.2.10/24",
                "dns_name": "host.example",
                "status": "active",
                "tags": "autoscan",
                "tenant": "Tenant A",
                "VRF": "N/A",
                "scantime": "2026-12-20 12:00:00",
            })
        return results_dir

    def test_scan_processor_write_is_atomic(self):
        with tempfile.TemporaryDirectory() as temp_dir:
            root = Path(temp_dir)
            results_dir = self.make_results_dir(root)
            output_file = root / "ipam_addresses.pending.csv"
            output_file.write_text("previous complete content\n", encoding="utf-8")

            with patch.object(scan_processor.os, "replace", side_effect=OSError("publish failed")):
                with self.assertRaisesRegex(OSError, "publish failed"):
                    scan_processor.process_scan_results_in_dir(str(results_dir), str(output_file))

            self.assertEqual(output_file.read_text(encoding="utf-8"), "previous complete content\n")
            self.assertEqual(list(root.glob("*.tmp")), [])

    def test_successful_processing_publishes_complete_rows(self):
        with tempfile.TemporaryDirectory() as temp_dir:
            root = Path(temp_dir)
            results_dir = self.make_results_dir(root)
            output_file = root / "ipam_addresses.pending.csv"

            scan_processor.process_scan_results_in_dir(str(results_dir), str(output_file))

            with output_file.open(newline="", encoding="utf-8") as file:
                rows = list(csv.DictReader(file))
            self.assertEqual(len(rows), 1)
            self.assertEqual(rows[0]["address"], "192.0.2.10/24")
            self.assertEqual(rows[0]["status"], "active")


if __name__ == "__main__":
    unittest.main()
