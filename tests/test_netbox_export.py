import csv
import importlib.util
import sys
import tempfile
import types
import unittest
from pathlib import Path
from types import SimpleNamespace
from unittest.mock import Mock, patch

from test_netbox_lookup_failures import load_importer


ROOT = Path(__file__).resolve().parents[1]


def load_exporter():
    pynetbox_stub = types.ModuleType("pynetbox")
    pynetbox_stub.api = Mock()
    connection_stub = types.ModuleType("netbox_connection")
    connection_stub.connect_to_netbox = Mock()
    with patch.dict(sys.modules, {"pynetbox": pynetbox_stub, "netbox_connection": connection_stub}):
        spec = importlib.util.spec_from_file_location("netbox_export_under_test", ROOT / "netbox_export.py")
        module = importlib.util.module_from_spec(spec)
        spec.loader.exec_module(module)
    return module


class NetBoxExportTests(unittest.TestCase):
    def setUp(self):
        self.temp = tempfile.TemporaryDirectory()
        self.root = Path(self.temp.name)
        self.module = load_exporter()

    def tearDown(self):
        self.temp.cleanup()

    def test_load_config_reads_credentials_and_rejects_missing_file_or_key(self):
        with patch.object(self.module, "SCRIPT_DIR", str(self.root)):
            with self.assertRaisesRegex(RuntimeError, "Configuration file not found"):
                self.module.load_config()

            (self.root / "var.ini").write_text("[credentials]\nurl=https://netbox.example\n", encoding="utf-8")
            with self.assertRaisesRegex(RuntimeError, "Missing configuration key"):
                self.module.load_config()

            (self.root / "var.ini").write_text(
                "[credentials]\nurl=https://netbox.example\ntoken=secret\n", encoding="utf-8"
            )
            self.assertEqual(self.module.load_config(), ("https://netbox.example", "secret"))

    def test_get_ipam_prefixes_returns_records_and_propagates_api_error(self):
        records = [SimpleNamespace(prefix="192.0.2.0/24")]
        endpoint = Mock()
        endpoint.all.return_value = iter(records)
        client = SimpleNamespace(ipam=SimpleNamespace(prefixes=endpoint))
        self.assertEqual(self.module.get_ipam_prefixes(client), records)

        endpoint.all.side_effect = RuntimeError("NetBox unavailable")
        with self.assertRaisesRegex(RuntimeError, "NetBox unavailable"):
            self.module.get_ipam_prefixes(client)

    def test_write_to_csv_serializes_object_and_dict_tags_and_optional_fields(self):
        prefixes = [
            SimpleNamespace(
                prefix="192.0.2.0/24",
                vrf=SimpleNamespace(name="CORP"),
                status=SimpleNamespace(value="active"),
                tags=[{"name": "first"}, SimpleNamespace(name="second")],
                tenant=SimpleNamespace(name="Tenant A"),
            ),
            SimpleNamespace(prefix="198.51.100.0/24", vrf=None, status=None, tags=None, tenant=None),
        ]
        with patch.object(self.module, "SCRIPT_DIR", str(self.root)):
            self.module.write_to_csv(prefixes, "prefixes.csv")

        with (self.root / "prefixes.csv").open(newline="", encoding="utf-8") as csv_file:
            reader = csv.DictReader(csv_file)
            self.assertEqual(reader.fieldnames, ["Prefix", "VRF", "Status", "Tags", "Tenant"])
            rows = list(reader)
        self.assertEqual(rows, [
            {"Prefix": "192.0.2.0/24", "VRF": "CORP", "Status": "active", "Tags": "first, second", "Tenant": "Tenant A"},
            {"Prefix": "198.51.100.0/24", "VRF": "N/A", "Status": "N/A", "Tags": "", "Tenant": "N/A"},
        ])

    def test_write_to_csv_emits_header_for_empty_prefix_list(self):
        with patch.object(self.module, "SCRIPT_DIR", str(self.root)):
            self.module.write_to_csv([], "empty.csv")
        with (self.root / "empty.csv").open(newline="", encoding="utf-8") as csv_file:
            self.assertEqual(list(csv.reader(csv_file)), [["Prefix", "VRF", "Status", "Tags", "Tenant"]])

    def test_export_main_skips_empty_output_and_exits_on_failure(self):
        logging_stub = types.ModuleType("logging_utils")
        logging_stub.configure_logging = Mock()
        with patch.dict(sys.modules, {"logging_utils": logging_stub}):
            with patch.object(self.module, "load_config", return_value=("url", "token")):
                with patch.object(self.module.netbox_connection, "connect_to_netbox", return_value=object()):
                    with patch.object(self.module, "get_ipam_prefixes", return_value=[]):
                        with patch.object(self.module, "write_to_csv") as write:
                            self.module.main()
                            write.assert_not_called()

            with patch.object(self.module, "load_config", side_effect=RuntimeError("bad config")):
                with patch.object(self.module.sys, "exit", side_effect=SystemExit) as exit_process:
                    with self.assertRaises(SystemExit):
                        self.module.main()
                    exit_process.assert_called_once_with(1)

        self.assertEqual(logging_stub.configure_logging.call_count, 2)

    def test_export_main_exits_on_api_or_file_failure(self):
        logging_stub = types.ModuleType("logging_utils")
        logging_stub.configure_logging = Mock()
        with patch.dict(sys.modules, {"logging_utils": logging_stub}):
            for failure_stage in ("api", "file"):
                with self.subTest(stage=failure_stage):
                    with patch.object(self.module, "load_config", return_value=("url", "token")):
                        with patch.object(self.module.netbox_connection, "connect_to_netbox", return_value=object()):
                            api_error = RuntimeError("NetBox unavailable") if failure_stage == "api" else None
                            prefix_records = [] if api_error else [SimpleNamespace(prefix="192.0.2.0/24")]
                            with patch.object(self.module, "get_ipam_prefixes", return_value=prefix_records, side_effect=api_error) as get_prefixes:
                                write_effect = OSError("disk full") if failure_stage == "file" else None
                                with patch.object(self.module, "write_to_csv", side_effect=write_effect) as write:
                                    with patch.object(self.module.sys, "exit", side_effect=SystemExit) as exit_process:
                                        with self.assertRaises(SystemExit):
                                            self.module.main()
                                    exit_process.assert_called_once_with(1)
                                    if failure_stage == "api":
                                        get_prefixes.assert_called_once()
                                        write.assert_not_called()
                                    else:
                                        write.assert_called_once()

    def test_import_main_reads_credentials_and_invokes_importer(self):
        importer = load_importer()
        (self.root / "var.ini").write_text(
            "[credentials]\nurl=https://netbox.example\ntoken=secret\n", encoding="utf-8"
        )
        logging_stub = types.ModuleType("logging_utils")
        logging_stub.configure_logging = Mock()
        with patch.object(importer, "SCRIPT_DIR", str(self.root)):
            with patch.dict(sys.modules, {"logging_utils": logging_stub}):
                with patch.object(importer, "write_data_to_netbox", return_value=True) as write:
                    importer.main()
        write.assert_called_once_with("https://netbox.example", "secret", str(self.root / "ipam_addresses.csv"))
        logging_stub.configure_logging.assert_called_once_with(app_name="netbox_import", script_dir=str(self.root))

    def test_import_main_rejects_missing_config(self):
        importer = load_importer()
        logging_stub = types.ModuleType("logging_utils")
        logging_stub.configure_logging = Mock()
        with patch.object(importer, "SCRIPT_DIR", str(self.root)):
            with patch.dict(sys.modules, {"logging_utils": logging_stub}):
                with self.assertRaisesRegex(RuntimeError, "Configuration file not found"):
                    importer.main()


if __name__ == "__main__":
    unittest.main()
