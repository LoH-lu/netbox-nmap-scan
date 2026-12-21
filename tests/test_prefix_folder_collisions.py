import importlib.util
import inspect
import logging
import shutil
import sys
import tempfile
import types
import unittest
from pathlib import Path
from unittest.mock import patch


ROOT = Path(__file__).resolve().parents[1]


def load_scheduler(temp_root):
    source = ROOT / "main.py"
    module_file = Path(temp_root) / "main.py"
    shutil.copyfile(source, module_file)

    stubs = {}
    for name in (
        "netbox_connection",
        "netbox_export",
        "netbox_import",
        "network_scan",
        "scan_processor",
    ):
        stubs[name] = types.ModuleType(name)

    logging_utils = types.ModuleType("logging_utils")
    logging_utils.configure_logging = lambda **kwargs: logging.getLogger("test_scheduler")
    stubs["logging_utils"] = logging_utils

    with patch.dict(sys.modules, stubs):
        spec = importlib.util.spec_from_file_location("scheduler_under_test", module_file)
        module = importlib.util.module_from_spec(spec)
        spec.loader.exec_module(module)
    return module


class PrefixFolderCollisionTests(unittest.TestCase):
    def setUp(self):
        self.temp = tempfile.TemporaryDirectory()
        self.module = load_scheduler(self.temp.name)

    def tearDown(self):
        self.temp.cleanup()

    def test_active_prefixes_include_vrf_id(self):
        record = types.SimpleNamespace(
            prefix="192.0.2.0/24",
            status=types.SimpleNamespace(value="active"),
            tags=[],
            custom_fields={},
            tenant=None,
            vrf=types.SimpleNamespace(name="CORP", id=7),
        )
        self.module.netbox_export.get_ipam_prefixes = lambda client: [record]

        prefixes = self.module.get_active_prefixes(
            object(),
            per_prefix_scan_interval=False,
            use_scanrm_cf=False,
            default_scan_interval_hours=4,
        )

        self.assertEqual(prefixes[0].get("vrf_id"), "7")

    def test_distinct_vrf_ids_colliding_on_folder_are_excluded(self):
        prefixes = [
            {"prefix": "192.0.2.0/24", "vrf": "CORP", "vrf_id": "7"},
            {"prefix": "192.0.2.0/24", "vrf": "CORP", "vrf_id": "8"},
            {"prefix": "198.51.100.0/24", "vrf": "CORP", "vrf_id": "8"},
        ]
        filter_collisions = getattr(self.module, "_filter_prefix_folder_collisions", None)
        self.assertTrue(callable(filter_collisions), "folder collision filter is unavailable")

        safe_prefixes, colliding_folders = filter_collisions(prefixes)

        self.assertEqual([item["prefix"] for item in safe_prefixes], ["198.51.100.0/24"])
        self.assertEqual(colliding_folders, {"192.0.2.0_24__CORP"})

    def test_noncolliding_prefixes_remain_eligible(self):
        prefixes = [
            {"prefix": "192.0.2.0/24", "vrf": "CORP", "vrf_id": "7"},
            {"prefix": "198.51.100.0/24", "vrf": "FINANCE", "vrf_id": "8"},
        ]
        filter_collisions = getattr(self.module, "_filter_prefix_folder_collisions", None)
        self.assertTrue(callable(filter_collisions), "folder collision filter is unavailable")

        safe_prefixes, colliding_folders = filter_collisions(prefixes)

        self.assertEqual(safe_prefixes, prefixes)
        self.assertEqual(colliding_folders, set())

    def test_cleanup_skips_ambiguous_folder(self):
        skip_folders = inspect.signature(self.module.cleanup_all_prefix_folders).parameters
        self.assertIn("skip_folders", skip_folders, "cleanup cannot exclude ambiguous folders")

        prefixes_dir = Path(self.module.PREFIXES_DIR)
        collision_dir = prefixes_dir / "192.0.2.0_24__CORP"
        collision_dir.mkdir(parents=True, exist_ok=True)
        scan_files = [
            collision_dir / f"nmap_results_2026-01-0{day}_00-00-00.csv"
            for day in (1, 2, 3)
        ]
        for path in scan_files:
            path.write_text("address,dns_name,status,tags,tenant,VRF,scantime\n", encoding="utf-8")
        ipam_file = collision_dir / "ipam_addresses.csv"
        ipam_file.write_text("address,status\n", encoding="utf-8")

        self.module.cleanup_all_prefix_folders(keep_last=2, skip_folders={collision_dir.name})

        self.assertTrue(all(path.exists() for path in scan_files))
        self.assertTrue(ipam_file.exists())


if __name__ == "__main__":
    unittest.main()
