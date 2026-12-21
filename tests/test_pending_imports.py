import tempfile
import unittest
from pathlib import Path
from unittest.mock import Mock, patch

from test_prefix_folder_collisions import load_scheduler


class PendingImportTests(unittest.TestCase):
    def setUp(self):
        self.temp = tempfile.TemporaryDirectory()
        self.module = load_scheduler(self.temp.name)

    def tearDown(self):
        self.temp.cleanup()

    def pending_file(self, folder_name):
        folder = Path(self.module.PREFIXES_DIR) / folder_name
        folder.mkdir(parents=True, exist_ok=True)
        pending = folder / "ipam_addresses.pending.csv"
        pending.write_text("address,status\n192.0.2.10/24,deprecated\n", encoding="utf-8")
        return folder, pending

    def test_failed_import_is_retried_and_removed_only_on_success(self):
        folder, pending = self.pending_file("192.0.2.0_24")
        writer = Mock(side_effect=[False, True])
        self.module.netbox_import.write_data_to_netbox = writer
        retry = getattr(self.module, "retry_pending_imports", None)
        self.assertTrue(callable(retry), "pending-import retry is unavailable")

        unresolved = retry("url", "token")
        self.assertEqual(unresolved, {folder.name})
        self.assertTrue(pending.exists())

        unresolved = retry("url", "token")
        self.assertEqual(unresolved, set())
        self.assertFalse(pending.exists())
        self.assertEqual(writer.call_count, 2)

    def test_retry_skips_collision_folders(self):
        folder, pending = self.pending_file("192.0.2.0_24__CORP")
        writer = Mock(return_value=True)
        self.module.netbox_import.write_data_to_netbox = writer
        retry = getattr(self.module, "retry_pending_imports", None)
        self.assertTrue(callable(retry), "pending-import retry is unavailable")
        collision_key = self.module._folder_collision_key(folder.name)

        unresolved = retry("url", "token", skip_folders={collision_key})

        self.assertEqual(unresolved, {folder.name})
        self.assertTrue(pending.exists())
        writer.assert_not_called()

    def run_scan_with_import_result(self, import_result):
        prefix = {
            "prefix": "192.0.2.0/24",
            "tenant": "Tenant A",
            "vrf": "N/A",
            "vrf_id": "N/A",
            "interval_hours": 4,
        }
        self.module.network_scan.run_nmap_on_prefix = Mock(return_value=([], True))
        output_paths = []

        def write_pending_csv(results_dir, output_csv):
            output_paths.append(Path(output_csv))
            Path(output_csv).write_text("address,status\n192.0.2.10/24,deprecated\n", encoding="utf-8")

        self.module.scan_processor.process_scan_results_in_dir = Mock(side_effect=write_pending_csv)
        self.module.netbox_import.write_data_to_netbox = Mock(return_value=import_result)
        self.module.run_scan_for_prefix("url", "token", prefix)
        return output_paths[0]

    def test_run_scan_keeps_pending_file_on_import_failure(self):
        output_path = self.run_scan_with_import_result(False)
        self.assertEqual(output_path.name, "ipam_addresses.pending.csv")
        self.assertTrue(output_path.exists())

    def test_run_scan_removes_pending_file_after_import_success(self):
        output_path = self.run_scan_with_import_result(True)
        self.assertEqual(output_path.name, "ipam_addresses.pending.csv")
        self.assertFalse(output_path.exists())

    def test_pending_folder_is_not_rescanned(self):
        prefix = {
            "prefix": "192.0.2.0/24",
            "tenant": "Tenant A",
            "vrf": "Corp",
            "vrf_id": "vrf-corp",
            "interval_hours": 4,
        }
        folder_name = self.module.sanitize_prefix_folder_name(prefix["prefix"], prefix["vrf"])
        retry = getattr(self.module, "retry_pending_imports", None)
        self.assertTrue(callable(retry), "pending-import retry is unavailable")
        self.module.load_scheduler_config = Mock(return_value=("url", "token", 4, False, False, 300, 2, 4))
        self.module.netbox_connection.connect_to_netbox = Mock(return_value=object())
        self.module.get_active_prefixes = Mock(return_value=[prefix])
        self.module.retry_pending_imports = Mock(return_value={folder_name.swapcase()})
        self.module.precreate_prefix_folders = Mock()
        self.module.cleanup_all_prefix_folders = Mock()
        self.module.is_scan_due = Mock(side_effect=AssertionError("pending prefix should be skipped"))
        executor = Mock()
        self.module._IN_PROGRESS.clear()

        with patch.object(self.module, "ThreadPoolExecutor", return_value=executor):
            with patch.object(self.module, "_submit_prefix_task", wraps=self.module._submit_prefix_task) as submit:
                with patch.object(self.module.time, "sleep", side_effect=KeyboardInterrupt):
                    with self.assertRaises(KeyboardInterrupt):
                        self.module.main()

        submit.assert_not_called()
        self.module.is_scan_due.assert_not_called()
        executor.submit.assert_not_called()
        executor.shutdown.assert_called_once_with(wait=True)


if __name__ == "__main__":
    unittest.main()
