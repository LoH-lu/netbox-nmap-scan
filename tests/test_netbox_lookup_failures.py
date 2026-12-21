import csv
import importlib.util
import sys
import tempfile
import types
import unittest
from pathlib import Path
from unittest.mock import Mock, patch


ROOT = Path(__file__).resolve().parents[1]


def load_importer():
    pynetbox = types.ModuleType("pynetbox")
    core = types.ModuleType("pynetbox.core")
    query = types.ModuleType("pynetbox.core.query")

    class RequestError(Exception):
        pass

    query.RequestError = RequestError
    core.query = query
    pynetbox.core = core

    urllib3 = types.ModuleType("urllib3")
    urllib3.exceptions = types.SimpleNamespace(InsecureRequestWarning=type("InsecureRequestWarning", (Warning,), {}))
    urllib3.disable_warnings = lambda warning: None

    netbox_connection = types.ModuleType("netbox_connection")
    netbox_connection.connect_to_netbox = lambda url, token: None

    fake_modules = {
        "pynetbox": pynetbox,
        "pynetbox.core": core,
        "pynetbox.core.query": query,
        "urllib3": urllib3,
        "netbox_connection": netbox_connection,
    }
    with patch.dict(sys.modules, fake_modules):
        spec = importlib.util.spec_from_file_location("netbox_import_under_test", ROOT / "netbox_import.py")
        module = importlib.util.module_from_spec(spec)
        spec.loader.exec_module(module)
    return module


class FakeEndpoint:
    def __init__(self, result=None, error=None):
        self.result = result
        self.error = error
        self.calls = []
        self.created = []

    def get(self, **kwargs):
        self.calls.append(kwargs)
        if self.error is not None:
            raise self.error
        return self.result

    def create(self, **kwargs):
        self.created.append(kwargs)
        return kwargs


class NetBoxLookupFailureTests(unittest.TestCase):
    def setUp(self):
        self.module = load_importer()

    def make_client(self, *, vrf_result=None, vrf_error=None, ip_result=None, ip_error=None):
        client = types.SimpleNamespace(
            ipam=types.SimpleNamespace(
                vrfs=FakeEndpoint(result=vrf_result, error=vrf_error),
                ip_addresses=FakeEndpoint(result=ip_result, error=ip_error),
            )
        )
        return client

    @staticmethod
    def row(vrf="N/A"):
        return {
            "address": "192.0.2.10/24",
            "status": "active",
            "scantime": "2026-12-21 12:00:00",
            "dns_name": "host.example",
            "tags": "autoscan",
            "tenant": "Tenant A",
            "VRF": vrf,
        }

    def test_ip_lookup_error_does_not_create_address(self):
        client = self.make_client(ip_error=RuntimeError("NetBox lookup unavailable"))
        with patch.object(self.module, "resolve_tags", return_value=[]):
            with self.assertRaisesRegex(RuntimeError, "lookup unavailable"):
                self.module._process_row(self.row(), client)

        self.assertEqual(client.ipam.ip_addresses.created, [])

    def test_vrf_lookup_error_aborts_row(self):
        client = self.make_client(vrf_error=RuntimeError("VRF lookup unavailable"))
        with patch.object(self.module, "resolve_tags", return_value=[]):
            with self.assertRaisesRegex(RuntimeError, "VRF lookup unavailable"):
                self.module._process_row(self.row("CORP"), client)

        self.assertEqual(client.ipam.ip_addresses.calls, [])
        self.assertEqual(client.ipam.ip_addresses.created, [])

    def test_confirmed_ip_absence_still_creates_address(self):
        client = self.make_client(ip_result=None)
        with patch.object(self.module, "resolve_tags", return_value=[{"name": "autoscan"}]):
            self.module._process_row(self.row(), client)

        self.assertEqual(len(client.ipam.ip_addresses.created), 1)
        self.assertEqual(client.ipam.ip_addresses.created[0]["address"], "192.0.2.10/24")

    def write_csv(self, path):
        with path.open("w", newline="", encoding="utf-8") as csv_file:
            writer = csv.DictWriter(csv_file, fieldnames=list(self.row()))
            writer.writeheader()
            writer.writerow(self.row())

    def test_importer_reports_row_failure(self):
        with tempfile.TemporaryDirectory() as folder:
            csv_path = Path(folder) / "addresses.csv"
            self.write_csv(csv_path)
            with patch.object(self.module, "connect_to_netbox", return_value=object()), patch.object(
                self.module, "_load_max_workers", return_value=1
            ), patch.object(self.module, "_process_row", side_effect=RuntimeError("row failed")):
                result = self.module.write_data_to_netbox("url", "token", str(csv_path))

        self.assertIs(result, False)

    def test_importer_reports_success_when_all_rows_succeed(self):
        with tempfile.TemporaryDirectory() as folder:
            csv_path = Path(folder) / "addresses.csv"
            self.write_csv(csv_path)
            with patch.object(self.module, "connect_to_netbox", return_value=object()), patch.object(
                self.module, "_load_max_workers", return_value=1
            ), patch.object(self.module, "_process_row", return_value=None):
                result = self.module.write_data_to_netbox("url", "token", str(csv_path))

        self.assertIs(result, True)


if __name__ == "__main__":
    unittest.main()
