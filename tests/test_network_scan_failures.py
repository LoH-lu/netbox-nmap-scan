import csv
import subprocess
import tempfile
import unittest
from datetime import datetime
from pathlib import Path
from unittest.mock import patch

import network_scan


SCAN_START = datetime(2026, 12, 21, 12, 0, 0)


class FakeCompletedProcess:
    def __init__(self, returncode, stdout="", stderr=""):
        self.returncode = returncode
        self.stdout = stdout
        self.stderr = stderr

    def communicate(self, timeout=None):
        return self.stdout, self.stderr


class FakeTimedOutProcess:
    def __init__(self):
        self.returncode = None
        self.communicate_calls = 0
        self.killed = False
        self.reaped = False

    def communicate(self, timeout=None):
        self.communicate_calls += 1
        if self.communicate_calls == 1:
            raise subprocess.TimeoutExpired(cmd=["nmap"], timeout=timeout)
        self.reaped = True
        return "", ""

    def kill(self):
        self.killed = True
        self.returncode = -9


class NetworkScanFailureTests(unittest.TestCase):
    def run_scan(self, output_folder, process):
        with patch.object(network_scan, "_read_scan_options", return_value=(False, True)):
            with patch.object(network_scan.subprocess, "Popen", return_value=process):
                return network_scan.run_nmap_on_prefix(
                    prefix="192.0.2.0/24",
                    tenant="Tenant A",
                    VRF="N/A",
                    script_start_time=SCAN_START,
                    output_folder=str(output_folder),
                )

    @staticmethod
    def result_files(folder):
        return list(Path(folder).glob("nmap_results_*.csv"))

    def test_nonzero_exit_does_not_publish_scan_history(self):
        with tempfile.TemporaryDirectory() as folder:
            results, success = self.run_scan(
                folder,
                FakeCompletedProcess(returncode=1, stderr="Nmap failed"),
            )

            self.assertFalse(success)
            self.assertEqual(results, [])
            self.assertEqual(self.result_files(folder), [])

    def test_timeout_kills_and_reaps_process(self):
        process = FakeTimedOutProcess()
        with tempfile.TemporaryDirectory() as folder:
            results, success = self.run_scan(folder, process)

            self.assertFalse(success)
            self.assertEqual(results, [])
            self.assertTrue(process.killed)
            self.assertTrue(process.reaped)
            self.assertEqual(self.result_files(folder), [])

    def test_successful_empty_scan_publishes_header_only_history(self):
        with tempfile.TemporaryDirectory() as folder:
            results, success = self.run_scan(folder, FakeCompletedProcess(returncode=0))

            self.assertTrue(success)
            self.assertEqual(results, [])
            files = self.result_files(folder)
            self.assertEqual(len(files), 1)
            with files[0].open(newline="", encoding="utf-8") as scan_file:
                rows = list(csv.DictReader(scan_file))
            self.assertEqual(rows, [])

    def test_failed_atomic_publish_does_not_leave_history_csv(self):
        with tempfile.TemporaryDirectory() as folder:
            with patch.object(network_scan.os, "replace", side_effect=OSError("publish failed")):
                results, success = self.run_scan(folder, FakeCompletedProcess(returncode=0))

            self.assertFalse(success)
            self.assertEqual(results, [])
            self.assertEqual(self.result_files(folder), [])
            self.assertEqual(list(Path(folder).glob("*.tmp")), [])


if __name__ == "__main__":
    unittest.main()
