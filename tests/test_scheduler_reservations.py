import tempfile
import unittest
from concurrent.futures import Future
from unittest.mock import Mock, patch

from test_prefix_folder_collisions import load_scheduler


class FakeExecutor:
    def __init__(self, *, fail_submit=False):
        self.fail_submit = fail_submit
        self.submit_calls = 0
        self.shutdown_called = False

    def submit(self, function, *args, **kwargs):
        self.submit_calls += 1
        if self.fail_submit:
            raise RuntimeError("executor rejected task")
        future = Future()
        future.set_result(None)
        return future

    def shutdown(self, wait=True):
        self.shutdown_called = True


class SchedulerReservationTests(unittest.TestCase):
    def setUp(self):
        self.temp = tempfile.TemporaryDirectory()
        self.module = load_scheduler(self.temp.name)
        self.module._IN_PROGRESS.clear()
        self.executor = None

    def tearDown(self):
        self.temp.cleanup()

    def run_until_sleep(self, prefixes, due_side_effect, *, fail_submit=False):
        module = self.module
        self.executor = FakeExecutor(fail_submit=fail_submit)
        module.load_scheduler_config = Mock(return_value=("url", "token", 4, False, False, 300, 2, 4))
        module.netbox_connection.connect_to_netbox = Mock(return_value=object())
        module.get_active_prefixes = Mock(return_value=prefixes)
        module.precreate_prefix_folders = Mock()
        module.cleanup_all_prefix_folders = Mock()
        module.is_scan_due = Mock(side_effect=due_side_effect)

        with patch.object(module, "ThreadPoolExecutor", return_value=self.executor):
            with patch.object(module.time, "sleep", side_effect=KeyboardInterrupt):
                with self.assertRaises(KeyboardInterrupt):
                    module.main()

    @staticmethod
    def prefix(prefix):
        return {
            "prefix": prefix,
            "tenant": "Tenant A",
            "vrf": "N/A",
            "vrf_id": "N/A",
            "interval_hours": 4,
        }

    def test_submit_failure_releases_reservation(self):
        prefix = self.prefix("192.0.2.0/24")
        self.run_until_sleep([prefix], [True], fail_submit=True)

        self.assertEqual(self.module._IN_PROGRESS, set())
        self.assertTrue(self.executor.shutdown_called)

    def test_future_completion_releases_reservation_without_result_loop(self):
        prefixes = [self.prefix("192.0.2.0/24"), self.prefix("198.51.100.0/24")]
        self.run_until_sleep(prefixes, [True, RuntimeError("due check failed")])

        self.assertEqual(self.executor.submit_calls, 1)
        self.assertEqual(self.module._IN_PROGRESS, set())
        self.assertTrue(self.executor.shutdown_called)


if __name__ == "__main__":
    unittest.main()
