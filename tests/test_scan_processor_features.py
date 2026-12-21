import csv
import tempfile
import unittest
from pathlib import Path

import scan_processor


SCAN_FIELDS = ["address", "dns_name", "status", "tags", "tenant", "VRF", "scantime"]


class ScanProcessorFeatureTests(unittest.TestCase):
    def setUp(self):
        self.temp = tempfile.TemporaryDirectory()
        self.root = Path(self.temp.name)
        self.results_dir = self.root / "scans"
        self.results_dir.mkdir()
        self.output = self.root / "ipam_addresses.pending.csv"

    def tearDown(self):
        self.temp.cleanup()

    def write_scan(self, name, rows):
        with (self.results_dir / name).open("w", newline="", encoding="utf-8") as scan_file:
            writer = csv.DictWriter(scan_file, fieldnames=SCAN_FIELDS)
            writer.writeheader()
            writer.writerows(rows)

    @staticmethod
    def row(address, *, dns_name="", tags="autoscan", tenant="N/A", vrf="N/A", scantime=""):
        return {
            "address": address,
            "dns_name": dns_name,
            "status": "active",
            "tags": tags,
            "tenant": tenant,
            "VRF": vrf,
            "scantime": scantime,
        }

    def read_output(self):
        with self.output.open(newline="", encoding="utf-8") as output_file:
            reader = csv.DictReader(output_file)
            return reader.fieldnames, list(reader)

    def test_missing_scan_history_raises_value_error(self):
        with self.assertRaisesRegex(ValueError, "No scan files found"):
            scan_processor.process_scan_results_in_dir(str(self.results_dir), str(self.output))

    def test_missing_optional_input_columns_use_documented_defaults(self):
        (self.results_dir / "nmap_results_2026-01-01_00-00-00.csv").write_text(
            "address\n192.0.2.10/24\n", encoding="utf-8"
        )

        scan_processor.process_scan_results_in_dir(str(self.results_dir), str(self.output))

        fields, rows = self.read_output()
        self.assertEqual(fields, ["address", "dns_name", "status", "scantime", "tags", "tenant", "VRF"])
        self.assertEqual(rows, [{
            "address": "192.0.2.10/24",
            "dns_name": "",
            "status": "active",
            "scantime": "",
            "tags": "autoscan",
            "tenant": "N/A",
            "VRF": "N/A",
        }])

    def test_malformed_scan_without_address_preserves_existing_output(self):
        (self.results_dir / "nmap_results_2026-01-01_00-00-00.csv").write_text(
            "status\nactive\n", encoding="utf-8"
        )
        self.output.write_text("previous complete content\n", encoding="utf-8")

        with self.assertRaises(KeyError):
            scan_processor.process_scan_results_in_dir(str(self.results_dir), str(self.output))

        self.assertEqual(self.output.read_text(encoding="utf-8"), "previous complete content\n")

    def test_single_scan_marks_all_rows_active_and_uses_schema_defaults(self):
        self.write_scan("nmap_results_2026-01-01_00-00-00.csv", [self.row("192.0.2.10/24")])

        scan_processor.process_scan_results_in_dir(str(self.results_dir), str(self.output))

        fields, rows = self.read_output()
        self.assertEqual(fields, ["address", "dns_name", "status", "scantime", "tags", "tenant", "VRF"])
        self.assertEqual(rows, [{
            "address": "192.0.2.10/24",
            "dns_name": "",
            "status": "active",
            "scantime": "",
            "tags": "autoscan",
            "tenant": "N/A",
            "VRF": "N/A",
        }])

    def test_two_scans_mark_current_rows_active_and_missing_rows_deprecated(self):
        self.write_scan(
            "nmap_results_2026-01-01_00-00-00.csv",
            [self.row("192.0.2.10/24", dns_name="old-name"), self.row("192.0.2.20/24")],
        )
        self.write_scan(
            "nmap_results_2026-01-02_00-00-00.csv",
            [self.row("192.0.2.10/24", dns_name="new-name")],
        )

        scan_processor.process_scan_results_in_dir(str(self.results_dir), str(self.output))

        _, rows = self.read_output()
        self.assertEqual([(row["address"], row["status"]) for row in rows], [
            ("192.0.2.10/24", "active"),
            ("192.0.2.20/24", "deprecated"),
        ])
        self.assertEqual(rows[0]["dns_name"], "new-name")
        self.assertEqual(rows[1]["dns_name"], "")

    def test_same_address_in_distinct_vrfs_is_not_collapsed(self):
        self.write_scan(
            "nmap_results_2026-01-01_00-00-00.csv",
            [self.row("192.0.2.10/24", vrf="CORP"), self.row("192.0.2.10/24", vrf="FINANCE")],
        )

        scan_processor.process_scan_results_in_dir(str(self.results_dir), str(self.output))

        _, rows = self.read_output()
        self.assertEqual([(row["address"], row["VRF"]) for row in rows], [
            ("192.0.2.10/24", "CORP"),
            ("192.0.2.10/24", "FINANCE"),
        ])

    def test_rows_are_sorted_by_numeric_ip_not_lexicographically(self):
        self.write_scan(
            "nmap_results_2026-01-01_00-00-00.csv",
            [self.row("192.0.2.10/24"), self.row("192.0.2.2/24")],
        )

        scan_processor.process_scan_results_in_dir(str(self.results_dir), str(self.output))

        _, rows = self.read_output()
        self.assertEqual([row["address"] for row in rows], ["192.0.2.2/24", "192.0.2.10/24"])

    def test_empty_latest_scan_deprecates_all_previous_rows(self):
        self.write_scan("nmap_results_2026-01-01_00-00-00.csv", [self.row("192.0.2.10/24")])
        self.write_scan("nmap_results_2026-01-02_00-00-00.csv", [])

        scan_processor.process_scan_results_in_dir(str(self.results_dir), str(self.output))

        _, rows = self.read_output()
        self.assertEqual([(row["address"], row["status"]) for row in rows], [("192.0.2.10/24", "deprecated")])


if __name__ == "__main__":
    unittest.main()
