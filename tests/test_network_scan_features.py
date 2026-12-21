import configparser
import csv
import tempfile
import unittest
from datetime import datetime
from pathlib import Path
from unittest.mock import patch

import network_scan


SCAN_START = datetime(2026, 12, 21, 12, 0, 0)


class FakeProcess:
    def __init__(self, *, returncode=0, stdout="", stderr=""):
        self.returncode = returncode
        self.stdout = stdout
        self.stderr = stderr

    def communicate(self, timeout=None):
        self.timeout = timeout
        return self.stdout, self.stderr


class NetworkScanFeatureTests(unittest.TestCase):
    def test_scan_options_default_to_enabled_and_read_explicit_false(self):
        with tempfile.TemporaryDirectory() as folder:
            with patch.object(network_scan, "SCRIPT_DIR", folder):
                self.assertEqual(network_scan._read_scan_options(), (True, True))
                config = configparser.ConfigParser()
                config["scan_options"] = {"enable_dns": "false", "enable_scantime": "false"}
                with (Path(folder) / "var.ini").open("w", encoding="utf-8") as config_file:
                    config.write(config_file)
                self.assertEqual(network_scan._read_scan_options(), (False, False))

    def test_parse_report_line_with_hostname_and_timestamp(self):
        result = network_scan._parse_nmap_report_line(
            "Nmap scan report for host.example (192.0.2.10)",
            "192.0.2.0/24",
            "Tenant A",
            "CORP",
            True,
        )

        self.assertEqual(result.address, "192.0.2.10/24")
        self.assertEqual(result.dns_name, "host.example")
        self.assertEqual(result.status, "active")
        self.assertEqual(result.tags, "autoscan")
        self.assertEqual(result.tenant, "Tenant A")
        self.assertEqual(result.VRF, "CORP")
        self.assertRegex(result.scantime, r"^\d{4}-\d{2}-\d{2} \d{2}:\d{2}:\d{2}$")

    def test_parse_ip_only_report_line_can_omit_timestamp(self):
        result = network_scan._parse_nmap_report_line(
            "Nmap scan report for 192.0.2.11", "192.0.2.0/24", "N/A", "N/A", False
        )
        self.assertEqual(result.address, "192.0.2.11/24")
        self.assertIsNone(result.dns_name)
        self.assertEqual(result.scantime, "")

    def test_parse_report_ignores_non_report_and_empty_address_lines(self):
        self.assertIsNone(network_scan._parse_nmap_report_line("Host is up", "192.0.2.0/24", "N/A", "N/A", True))
        self.assertIsNone(network_scan._parse_nmap_report_line("Nmap scan report for ", "192.0.2.0/24", "N/A", "N/A", True))

    def test_ensure_prefix_info_does_not_overwrite_scheduler_metadata(self):
        with tempfile.TemporaryDirectory() as folder:
            info = Path(folder) / "prefix.info"
            info.write_text("prefix=192.0.2.0/24\nscan_interval_hours=8\n", encoding="utf-8")

            network_scan._ensure_prefix_info(folder, "198.51.100.0/24")

            self.assertEqual(info.read_text(encoding="utf-8"), "prefix=192.0.2.0/24\nscan_interval_hours=8\n")

    def test_run_nmap_uses_documented_flags_and_publishes_parsed_csv(self):
        output = "Nmap scan report for host.example (192.0.2.10)\nHost is up\nNmap scan report for 192.0.2.11\n"
        for enable_dns, expected_dns_flag in ((True, "-R"), (False, "-n")):
            with self.subTest(enable_dns=enable_dns), tempfile.TemporaryDirectory() as folder:
                process = FakeProcess(stdout=output)
                with patch.object(network_scan, "_read_scan_options", return_value=(enable_dns, False)):
                    with patch.object(network_scan.subprocess, "Popen", return_value=process) as popen:
                        results, success = network_scan.run_nmap_on_prefix(
                            prefix="192.0.2.0/24",
                            tenant="Tenant A",
                            VRF="N/A",
                            script_start_time=SCAN_START,
                            output_folder=folder,
                        )

                self.assertTrue(success)
                self.assertEqual([result.address for result in results], ["192.0.2.10/24", "192.0.2.11/24"])
                self.assertEqual(results[0].dns_name, "host.example")
                self.assertEqual(results[0].scantime, "")
                self.assertEqual(process.timeout, network_scan.NMAP_TIMEOUT_SECONDS)
                command = popen.call_args.args[0]
                self.assertEqual(command[0:2], ["nmap", "-sn"])
                self.assertIn("-T4", command)
                self.assertIn("--min-parallelism", command)
                self.assertIn("--max-retries", command)
                self.assertIn(expected_dns_flag, command)
                self.assertEqual(command[-1], "192.0.2.0/24")

                files = list(Path(folder).glob("nmap_results_*.csv"))
                self.assertEqual(len(files), 1)
                with files[0].open(newline="", encoding="utf-8") as scan_file:
                    reader = csv.DictReader(scan_file)
                    self.assertEqual(reader.fieldnames, network_scan.OUTPUT_FIELDNAMES)
                    rows = list(reader)
                self.assertEqual([row["address"] for row in rows], ["192.0.2.10/24", "192.0.2.11/24"])
                self.assertEqual(rows[0]["dns_name"], "host.example")
                self.assertEqual(rows[0]["status"], "active")

    def test_missing_nmap_or_unexpected_subprocess_error_does_not_publish_history(self):
        for error in (FileNotFoundError("nmap missing"), RuntimeError("process failed")):
            with self.subTest(error=type(error).__name__), tempfile.TemporaryDirectory() as folder:
                with patch.object(network_scan, "_read_scan_options", return_value=(False, False)):
                    with patch.object(network_scan.subprocess, "Popen", side_effect=error):
                        results, success = network_scan.run_nmap_on_prefix(
                            prefix="192.0.2.0/24",
                            tenant="N/A",
                            VRF="N/A",
                            script_start_time=SCAN_START,
                            output_folder=folder,
                        )
                self.assertEqual((results, success), ([], False))
                self.assertEqual(list(Path(folder).glob("nmap_results_*.csv")), [])
                self.assertEqual(list(Path(folder).glob("*.tmp")), [])


if __name__ == "__main__":
    unittest.main()
