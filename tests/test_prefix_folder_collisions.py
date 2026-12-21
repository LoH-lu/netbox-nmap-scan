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
    module_file = Path(temp_root) / "main.py"
    shutil.copyfile(ROOT / "main.py", module_file)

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


def make_prefix(prefix, vrf_name, vrf_id, *, scanrm=False):
    return types.SimpleNamespace(
        prefix=prefix,
        status=types.SimpleNamespace(value="active"),
        tags=[],
        custom_fields={"scanrm": scanrm},
        tenant=None,
        vrf=types.SimpleNamespace(name=vrf_name, id=vrf_id),
    )


class PrefixFolderCollisionTests(unittest.TestCase):
    def setUp(self):
        self.temp = tempfile.TemporaryDirectory()
        self.module = load_scheduler(self.temp.name)

    def tearDown(self):
        self.temp.cleanup()

    def active_prefixes(self, records, *, use_scanrm_cf=False):
        self.module.netbox_export.get_ipam_prefixes = lambda client: records
        collision_folders = set()
        signature = inspect.signature(self.module.get_active_prefixes)
        self.assertIn("collision_folders", signature.parameters, "collision check does not include raw prefixes")
        active = self.module.get_active_prefixes(
            object(),
            per_prefix_scan_interval=False,
            use_scanrm_cf=use_scanrm_cf,
            default_scan_interval_hours=4,
            collision_folders=collision_folders,
        )
        return active, collision_folders

    def test_active_prefixes_include_vrf_id(self):
        self.module.netbox_export.get_ipam_prefixes = lambda client: [make_prefix("192.0.2.0/24", "CORP", 7)]
        active = self.module.get_active_prefixes(
            object(),
            per_prefix_scan_interval=False,
            use_scanrm_cf=False,
            default_scan_interval_hours=4,
        )
        self.assertEqual(active[0].get("vrf_id"), "7")

    def test_distinct_vrf_ids_colliding_on_folder_are_excluded(self):
        records = [
            make_prefix("192.0.2.0/24", "CORP", 7),
            make_prefix("192.0.2.0/24", "CORP", 8),
            make_prefix("198.51.100.0/24", "CORP", 8),
        ]
        active, collision_folders = self.active_prefixes(records)

        self.assertEqual([item["prefix"] for item in active], ["198.51.100.0/24"])
        self.assertEqual(collision_folders, {"192.0.2.0_24__corp"})

    def test_excluded_prefix_participates_in_collision_detection(self):
        records = [
            make_prefix("192.0.2.0/24", "Ops", 7),
            make_prefix("192.0.2.0/24", "Ops", 8, scanrm=True),
        ]
        active, collision_folders = self.active_prefixes(records, use_scanrm_cf=True)

        self.assertEqual(active, [])
        self.assertEqual(collision_folders, {"192.0.2.0_24__ops"})

    def test_casefolded_vrf_names_collide(self):
        records = [
            make_prefix("192.0.2.0/24", "Corp", 7),
            make_prefix("192.0.2.0/24", "CORP", 8),
        ]
        active, collision_folders = self.active_prefixes(records)

        self.assertEqual(active, [])
        self.assertEqual(collision_folders, {"192.0.2.0_24__corp"})

    def test_noncolliding_prefixes_remain_eligible(self):
        records = [
            make_prefix("192.0.2.0/24", "CORP", 7),
            make_prefix("198.51.100.0/24", "FINANCE", 8),
        ]
        active, collision_folders = self.active_prefixes(records)

        self.assertEqual([item["prefix"] for item in active], ["192.0.2.0/24", "198.51.100.0/24"])
        self.assertEqual(collision_folders, set())

    def test_cleanup_skips_ambiguous_folder_case_insensitively(self):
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

        self.module.cleanup_all_prefix_folders(
            keep_last=2,
            skip_folders={"192.0.2.0_24__corp"},
        )

        self.assertTrue(all(path.exists() for path in scan_files))
        self.assertTrue(ipam_file.exists())


if __name__ == "__main__":
    unittest.main()
