import tempfile
import unittest
from datetime import datetime, timedelta
from pathlib import Path
from types import SimpleNamespace
from unittest.mock import Mock

from test_prefix_folder_collisions import load_scheduler


class SchedulerFeatureTests(unittest.TestCase):
    def setUp(self):
        self.temp = tempfile.TemporaryDirectory()
        self.module = load_scheduler(self.temp.name)

    def tearDown(self):
        self.temp.cleanup()

    def write_config(self, content):
        (Path(self.module.SCRIPT_DIR) / "var.ini").write_text(content, encoding="utf-8")

    def test_load_scheduler_config_reads_options_and_applies_minimums(self):
        self.write_config(
            "[credentials]\nurl=https://netbox.example\ntoken=secret\n"
            "[scan_options]\nscan_interval_hours=0\nper_prefix_scan_interval=true\n"
            "use_scanrm_cf=yes\nscheduler_sleep_seconds=1\nscan_max_workers=0\n"
            "nmap_results_keep_last=1\n"
        )

        self.assertEqual(
            self.module.load_scheduler_config(),
            ("https://netbox.example", "secret", 1, True, True, 5, 1, 2),
        )

    def test_load_scheduler_config_raises_when_file_is_missing(self):
        with self.assertRaisesRegex(RuntimeError, "Configuration file not found"):
            self.module.load_scheduler_config()

    def test_missing_optional_scheduler_options_use_code_defaults(self):
        self.write_config("[credentials]\nurl=https://netbox.example\ntoken=secret\n")

        self.assertEqual(
            self.module.load_scheduler_config(),
            ("https://netbox.example", "secret", 4, False, False, 300, 5, 4),
        )

    def test_malformed_scheduler_options_fall_back_individually(self):
        base = {
            "scan_interval_hours": "9",
            "per_prefix_scan_interval": "true",
            "use_scanrm_cf": "true",
            "scheduler_sleep_seconds": "60",
            "scan_max_workers": "2",
            "nmap_results_keep_last": "6",
        }
        expected = {
            "scan_interval_hours": ("https://netbox.example", "secret", 4, True, True, 60, 2, 6),
            "per_prefix_scan_interval": ("https://netbox.example", "secret", 9, False, True, 60, 2, 6),
            "use_scanrm_cf": ("https://netbox.example", "secret", 9, True, False, 60, 2, 6),
            "scheduler_sleep_seconds": ("https://netbox.example", "secret", 9, True, True, 300, 2, 6),
            "scan_max_workers": ("https://netbox.example", "secret", 9, True, True, 60, 5, 6),
            "nmap_results_keep_last": ("https://netbox.example", "secret", 9, True, True, 60, 2, 4),
        }
        for invalid_option, want in expected.items():
            with self.subTest(option=invalid_option):
                options = dict(base)
                options[invalid_option] = "not-a-valid-value"
                scan_options = "".join(f"{key}={value}\n" for key, value in options.items())
                self.write_config(
                    "[credentials]\nurl=https://netbox.example\ntoken=secret\n"
                    f"[scan_options]\n{scan_options}"
                )
                self.assertEqual(self.module.load_scheduler_config(), want)

    def test_sanitize_prefix_folder_name_includes_only_real_vrf(self):
        self.assertEqual(self.module.sanitize_prefix_folder_name("192.0.2.0/24", "N/A"), "192.0.2.0_24")
        self.assertEqual(self.module.sanitize_prefix_folder_name("2001:db8::/32", "corp"), "2001_db8___32__corp")

    def test_boolean_and_interval_coercion(self):
        for value in (True, 1, 1.0, " YES ", "on"):
            with self.subTest(value=value):
                self.assertTrue(self.module._parse_bool(value))
        for value in (None, False, 0, "no", "maybe"):
            with self.subTest(value=value):
                self.assertFalse(self.module._parse_bool(value))

        self.assertEqual(self.module._parse_interval_hours(3), 3)
        self.assertEqual(self.module._parse_interval_hours("2.5"), 2)
        for value in (None, True, 0, -1, "invalid", ""):
            with self.subTest(value=value):
                self.assertIsNone(self.module._parse_interval_hours(value))

    def test_get_active_prefixes_uses_custom_field_not_tag_for_exclusion(self):
        records = [
            SimpleNamespace(prefix="192.0.2.0/24", status=SimpleNamespace(value="active"), tags=[], custom_fields={"scaninterval": 9}, tenant=None, vrf=None),
            SimpleNamespace(prefix="198.51.100.0/24", status=SimpleNamespace(value="active"), tags=[], custom_fields={"scanrm": "yes"}, tenant=None, vrf=None),
            SimpleNamespace(prefix="203.0.113.0/24", status=SimpleNamespace(value="active"), tags=[SimpleNamespace(name="Disable Automatic Scanning")], custom_fields={}, tenant=None, vrf=None),
            SimpleNamespace(prefix="10.0.0.0/24", status=SimpleNamespace(value="reserved"), tags=[], custom_fields={}, tenant=None, vrf=None),
        ]
        self.module.netbox_export.get_ipam_prefixes = lambda _client: records

        active = self.module.get_active_prefixes(
            object(),
            per_prefix_scan_interval=True,
            use_scanrm_cf=True,
            default_scan_interval_hours=4,
        )

        self.assertEqual(
            active,
            [
                {"prefix": "192.0.2.0/24", "tenant": "N/A", "vrf": "N/A", "vrf_id": "N/A", "interval_hours": 9},
                {"prefix": "203.0.113.0/24", "tenant": "N/A", "vrf": "N/A", "vrf_id": "N/A", "interval_hours": 4},
            ],
        )

    def test_prefix_info_round_trip_and_legacy_read(self):
        prefix_dir = Path(self.module.PREFIXES_DIR) / "192.0.2.0_24"
        self.module.write_prefix_info(str(prefix_dir), " 192.0.2.0/24 ", 6)
        self.assertEqual(self.module.read_prefix_info(str(prefix_dir)), ("192.0.2.0/24", 6, False))

        (prefix_dir / "prefix.info").write_text("192.0.2.0/24\n", encoding="utf-8")
        self.assertEqual(self.module.read_prefix_info(str(prefix_dir)), ("192.0.2.0/24", None, True))

    def test_scan_is_due_without_history_and_respects_interval_with_history(self):
        prefix_dir = Path(self.module.PREFIXES_DIR) / "192.0.2.0_24"
        prefix_dir.mkdir(parents=True)
        self.assertTrue(self.module.is_scan_due(str(prefix_dir), 4, "192.0.2.0/24", 4))
        self.assertEqual(self.module.read_prefix_info(str(prefix_dir)), ("192.0.2.0/24", 4, False))

        recent = datetime.now().strftime("%Y-%m-%d_%H-%M-%S")
        (prefix_dir / f"nmap_results_{recent}.csv").write_text("address,status\n", encoding="utf-8")
        self.assertFalse(self.module.is_scan_due(str(prefix_dir), 4, "192.0.2.0/24", 4))

        old = (datetime.now() - timedelta(hours=5)).strftime("%Y-%m-%d_%H-%M-%S")
        old_file = prefix_dir / f"nmap_results_{old}.csv"
        old_file.write_text("address,status\n", encoding="utf-8")
        (prefix_dir / f"nmap_results_{recent}.csv").unlink()
        self.assertTrue(self.module.is_scan_due(str(prefix_dir), 4, "192.0.2.0/24", 4))

    def test_cleanup_keeps_newest_scan_files_and_removes_legacy_ipam_file(self):
        prefix_dir = Path(self.module.PREFIXES_DIR) / "192.0.2.0_24"
        prefix_dir.mkdir(parents=True)
        for day in (1, 2, 3):
            (prefix_dir / f"nmap_results_2026-01-0{day}_00-00-00.csv").write_text("data\n", encoding="utf-8")
        stale_ipam = prefix_dir / "ipam_addresses.csv"
        stale_ipam.write_text("old\n", encoding="utf-8")

        deleted_scans, deleted_ipam = self.module.cleanup_prefix_folder(str(prefix_dir), keep_last=2)

        self.assertEqual((deleted_scans, deleted_ipam), (1, 1))
        self.assertFalse((prefix_dir / "nmap_results_2026-01-01_00-00-00.csv").exists())
        self.assertTrue((prefix_dir / "nmap_results_2026-01-02_00-00-00.csv").exists())
        self.assertTrue((prefix_dir / "nmap_results_2026-01-03_00-00-00.csv").exists())
        self.assertFalse(stale_ipam.exists())

    def test_precreate_prefix_folders_writes_effective_metadata(self):
        self.module.precreate_prefix_folders([{"prefix": "192.0.2.0/24", "vrf": "N/A", "interval_hours": 7}])
        prefix_dir = Path(self.module.PREFIXES_DIR) / "192.0.2.0_24"
        self.assertEqual(self.module.read_prefix_info(str(prefix_dir)), ("192.0.2.0/24", 7, False))

    def test_run_scan_failure_skips_processing_and_import(self):
        prefix = {"prefix": "192.0.2.0/24", "tenant": "Tenant A", "vrf": "N/A", "interval_hours": 4}
        self.module.network_scan.run_nmap_on_prefix = Mock(return_value=([], False))
        self.module.scan_processor.process_scan_results_in_dir = Mock()
        self.module.netbox_import.write_data_to_netbox = Mock()

        self.module.run_scan_for_prefix("url", "token", prefix)

        self.module.scan_processor.process_scan_results_in_dir.assert_not_called()
        self.module.netbox_import.write_data_to_netbox.assert_not_called()

    def test_run_scan_processes_results_and_removes_pending_file_only_on_success(self):
        prefix = {"prefix": "192.0.2.0/24", "tenant": "Tenant A", "vrf": "N/A", "interval_hours": 4}
        self.module.network_scan.run_nmap_on_prefix = Mock(return_value=([], True))
        imported_files = []

        def write_pending(_results_dir, output_csv):
            path = Path(output_csv)
            path.write_text("address,status\n", encoding="utf-8")
            imported_files.append(path)

        self.module.scan_processor.process_scan_results_in_dir = Mock(side_effect=write_pending)
        self.module.netbox_import.write_data_to_netbox = Mock(return_value=False)
        self.module.run_scan_for_prefix("url", "token", prefix)
        self.assertTrue(imported_files[-1].exists())

        self.module.netbox_import.write_data_to_netbox = Mock(return_value=True)
        self.module.run_scan_for_prefix("url", "token", prefix)
        self.assertFalse(imported_files[-1].exists())
        self.assertEqual(self.module.scan_processor.process_scan_results_in_dir.call_count, 2)


if __name__ == "__main__":
    unittest.main()
