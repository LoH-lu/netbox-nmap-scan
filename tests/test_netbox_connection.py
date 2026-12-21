import importlib.util
import sys
import tempfile
import types
import unittest
from pathlib import Path
from unittest.mock import Mock, patch


ROOT = Path(__file__).resolve().parents[1]


def load_connection():
    requests_stub = types.ModuleType("requests")

    class RequestException(Exception):
        pass

    class ConnectionError(RequestException):
        pass

    requests_stub.RequestException = RequestException
    requests_stub.ConnectionError = ConnectionError
    requests_stub.Session = Mock()
    pynetbox_stub = types.ModuleType("pynetbox")
    pynetbox_stub.api = Mock()
    fake_modules = {"requests": requests_stub, "pynetbox": pynetbox_stub}
    with patch.dict(sys.modules, fake_modules):
        spec = importlib.util.spec_from_file_location("netbox_connection_under_test", ROOT / "netbox_connection.py")
        module = importlib.util.module_from_spec(spec)
        spec.loader.exec_module(module)
    return module


class NetBoxConnectionTests(unittest.TestCase):
    def setUp(self):
        self.module = load_connection()

    def make_response(self, payload):
        response = Mock()
        response.json.return_value = payload
        return response

    def test_connection_normalizes_url_configures_session_and_returns_client(self):
        session = Mock()
        session.get.return_value = self.make_response({"netbox-version": "4.2"})
        client = Mock()

        with patch.object(self.module.requests, "Session", return_value=session):
            with patch.object(self.module.pynetbox, "api", return_value=client) as api:
                result = self.module.connect_to_netbox("https://netbox.example///", "secret")

        self.assertIs(result, client)
        self.assertFalse(session.verify)
        session.get.assert_called_once_with(
            "https://netbox.example/api/status/",
            headers={"Authorization": "Token secret"},
            timeout=15,
        )
        api.assert_called_once_with("https://netbox.example", "secret")
        self.assertIs(client.http_session, session)

    def test_request_failure_is_wrapped_as_runtime_error(self):
        session = Mock()
        session.get.side_effect = self.module.requests.ConnectionError("offline")
        with patch.object(self.module.requests, "Session", return_value=session):
            with self.assertRaisesRegex(RuntimeError, "Failed to connect to NetBox"):
                self.module.connect_to_netbox("https://netbox.example", "secret")

    def test_invalid_json_is_wrapped_as_runtime_error(self):
        session = Mock()
        response = Mock()
        response.json.side_effect = ValueError("not json")
        session.get.return_value = response
        with patch.object(self.module.requests, "Session", return_value=session):
            with self.assertRaisesRegex(RuntimeError, "invalid JSON"):
                self.module.connect_to_netbox("https://netbox.example", "secret")

    def test_unexpected_status_payload_is_rejected(self):
        session = Mock()
        session.get.return_value = self.make_response({"status": "ok"})
        with patch.object(self.module.requests, "Session", return_value=session):
            with self.assertRaisesRegex(RuntimeError, "Unexpected response payload"):
                self.module.connect_to_netbox("https://netbox.example", "secret")


if __name__ == "__main__":
    unittest.main()
