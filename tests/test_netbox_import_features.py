import csv
import tempfile
import unittest
from pathlib import Path
from types import SimpleNamespace
from unittest.mock import Mock, patch

from test_netbox_lookup_failures import load_importer


class FakeTagEndpoint:
    def __init__(self):
        self.calls = []
        self.created = []
        self.by_name = {"Exact Tag": SimpleNamespace(name="Exact Tag", slug="exact-tag")}
        self.by_slug = {"existing-slug": SimpleNamespace(name="Existing Tag", slug="existing-slug")}

    def get(self, **kwargs):
        self.calls.append(kwargs)
        if "name" in kwargs:
            return self.by_name.get(kwargs["name"])
        return self.by_slug.get(kwargs["slug"])

    def create(self, data):
        self.created.append(data)
        if data["name"] == "bad":
            raise RuntimeError("tag creation denied")
        return SimpleNamespace(name=data["name"], slug=data["slug"])


class FakeAddressEndpoint:
    def __init__(self):
        self.created = []

    def create(self, **kwargs):
        self.created.append(kwargs)
        return kwargs


class NetBoxImportFeatureTests(unittest.TestCase):
    def setUp(self):
        self.module = load_importer()

    def test_slugify_normalizes_spaces_punctuation_and_repeated_separators(self):
        self.assertEqual(self.module._slugify("  Server_Room.Production!! "), "server-room-production")

    def test_resolve_tags_uses_exact_name_slug_creation_and_stable_deduplication(self):
        tags = FakeTagEndpoint()
        client = SimpleNamespace(extras=SimpleNamespace(tags=tags))

        result = self.module.resolve_tags(client, "Exact Tag, existing-slug, New Tag, Exact Tag, ,")

        self.assertEqual(result, [
            {"name": "Exact Tag"},
            {"name": "Existing Tag"},
            {"name": "New Tag"},
        ])
        self.assertEqual(tags.created, [{"name": "New Tag", "slug": "new-tag"}])
        self.assertEqual(tags.calls[0], {"name": "Exact Tag"})
        self.assertEqual(tags.calls[1], {"name": "existing-slug"})

    def test_resolve_tags_skips_tag_when_creation_fails_and_handles_empty_value(self):
        tags = FakeTagEndpoint()
        client = SimpleNamespace(extras=SimpleNamespace(tags=tags))

        self.assertEqual(self.module.resolve_tags(client, ""), [])
        self.assertEqual(self.module.resolve_tags(client, "bad"), [])
        self.assertEqual(tags.created, [{"name": "bad", "slug": "bad"}])

    def test_normalize_and_merge_tags_preserve_order_without_duplicates(self):
        existing = [{"name": "first"}, SimpleNamespace(name="second"), {"slug": "third"}]

        self.assertEqual(self.module._normalize_tags(existing), [
            {"name": "first"}, {"name": "second"}, {"name": "third"}
        ])
        self.assertEqual(self.module._merge_tags(existing, [{"name": "second"}, {"name": "fourth"}]), [
            {"name": "first"}, {"name": "second"}, {"name": "third"}, {"name": "fourth"}
        ])

    def test_lookup_vrf_handles_unspecified_missing_and_found_records(self):
        endpoint = Mock()
        client = SimpleNamespace(ipam=SimpleNamespace(vrfs=endpoint))
        self.assertIsNone(self.module._lookup_vrf(client, "N/A"))
        endpoint.get.assert_not_called()

        endpoint.get.return_value = None
        self.assertIsNone(self.module._lookup_vrf(client, "MISSING"))
        endpoint.get.assert_called_once_with(name="MISSING")

        endpoint.get.return_value = SimpleNamespace(id=42)
        self.assertEqual(self.module._lookup_vrf(client, "CORP"), {"id": 42})

    def test_create_new_address_sends_expected_netbox_payload(self):
        addresses = FakeAddressEndpoint()
        client = SimpleNamespace(ipam=SimpleNamespace(ip_addresses=addresses))
        row = {"status": "active", "scantime": "2026-12-21 12:00:00", "dns_name": "host.example"}

        self.module._create_new_address(
            client,
            "192.0.2.10/24",
            row,
            [{"name": "autoscan"}],
            {"name": "Tenant A"},
            {"id": 42},
        )

        self.assertEqual(addresses.created, [{
            "address": "192.0.2.10/24",
            "status": "active",
            "custom_fields": {"scantime": "2026-12-21 12:00:00"},
            "dns_name": "host.example",
            "tags": [{"name": "autoscan"}],
            "tenant": {"name": "Tenant A"},
            "vrf": {"id": 42},
        }])

    def test_update_existing_address_reconciles_non_dhcp_fields(self):
        existing = SimpleNamespace(
            tags=[{"name": "manual"}],
            status=SimpleNamespace(value="active"),
            custom_fields={},
            dns_name="old.example",
            tenant={"name": "Old Tenant"},
            vrf={"id": 1},
            save=Mock(),
        )

        self.module._update_existing_address(
            existing,
            {"status": "deprecated", "dns_name": "", "scantime": "today"},
            [{"name": "autoscan"}],
            {"name": "Tenant A"},
            {"id": 42},
        )

        self.assertEqual(existing.status, "deprecated")
        self.assertEqual(existing.dns_name, "old.example")
        self.assertEqual(existing.tenant, {"name": "Tenant A"})
        self.assertEqual(existing.vrf, {"id": 42})
        self.assertEqual(existing.custom_fields, {"scantime": "today"})
        self.assertEqual(existing.tags, [{"name": "manual"}, {"name": "autoscan"}])
        existing.save.assert_called_once_with()

    def test_update_existing_dhcp_address_only_changes_scan_metadata_and_tags(self):
        existing = SimpleNamespace(
            tags=[{"name": "manual"}],
            status=SimpleNamespace(value="DHCP"),
            custom_fields={"other": "preserved"},
            dns_name="dhcp.example",
            tenant={"name": "Old Tenant"},
            vrf={"id": 1},
            save=Mock(),
        )

        self.module._update_existing_address(
            existing,
            {"status": "deprecated", "dns_name": "new.example", "scantime": "today"},
            [{"name": "autoscan"}],
            {"name": "New Tenant"},
            {"id": 42},
        )

        self.assertEqual(existing.status.value, "DHCP")
        self.assertEqual(existing.dns_name, "dhcp.example")
        self.assertEqual(existing.tenant, {"name": "Old Tenant"})
        self.assertEqual(existing.vrf, {"id": 1})
        self.assertEqual(existing.custom_fields, {"other": "preserved", "scantime": "today"})
        self.assertEqual(existing.tags, [{"name": "manual"}, {"name": "autoscan"}])
        existing.save.assert_called_once_with()

    def write_csv(self, path, rows):
        fields = ["address", "dns_name", "status", "scantime", "tags", "tenant", "VRF"]
        with path.open("w", newline="", encoding="utf-8") as csv_file:
            writer = csv.DictWriter(csv_file, fieldnames=fields)
            writer.writeheader()
            writer.writerows(rows)

    def test_empty_csv_is_successful_and_uses_configured_relative_path(self):
        with tempfile.TemporaryDirectory() as folder:
            self.write_csv(Path(folder) / "empty.csv", [])
            with patch.object(self.module, "SCRIPT_DIR", folder):
                with patch.object(self.module, "_load_max_workers", return_value=1):
                    with patch.object(self.module, "connect_to_netbox", return_value=object()) as connect:
                        self.assertTrue(self.module.write_data_to_netbox("url", "token", "empty.csv"))
            connect.assert_called_once_with("url", "token")

    def test_duplicate_ip_request_error_is_non_fatal_but_other_request_error_fails(self):
        request_error = self.module.pynetbox.core.query.RequestError
        row = {"address": "192.0.2.10/24", "dns_name": "", "status": "active", "scantime": "", "tags": "", "tenant": "N/A", "VRF": "N/A"}

        for message, expected in (("Duplicate IP address already exists", True), ("permission denied", False)):
            with self.subTest(message=message), tempfile.TemporaryDirectory() as folder:
                csv_path = Path(folder) / "addresses.csv"
                self.write_csv(csv_path, [row])
                with patch.object(self.module, "_load_max_workers", return_value=1):
                    with patch.object(self.module, "connect_to_netbox", return_value=object()):
                        with patch.object(self.module, "_process_row", side_effect=request_error(message)):
                            result = self.module.write_data_to_netbox("url", "token", str(csv_path))
                self.assertIs(result, expected)


if __name__ == "__main__":
    unittest.main()
