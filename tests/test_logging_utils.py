import logging
import tempfile
import unittest
from logging.handlers import TimedRotatingFileHandler
from pathlib import Path

import logging_utils


class LoggingUtilsTests(unittest.TestCase):
    def setUp(self):
        self.temp = tempfile.TemporaryDirectory()
        self.root = Path(self.temp.name)
        self.logger_name = f"test_logging_utils.{id(self)}"
        self.logger = logging.getLogger(self.logger_name)
        self.original_level = self.logger.level
        self.original_propagate = self.logger.propagate
        self.original_handlers = list(self.logger.handlers)
        for handler in self.original_handlers:
            self.logger.removeHandler(handler)

    def tearDown(self):
        for handler in list(self.logger.handlers):
            self.logger.removeHandler(handler)
            handler.close()
        for handler in self.original_handlers:
            self.logger.addHandler(handler)
        self.logger.setLevel(self.original_level)
        self.logger.propagate = self.original_propagate
        self.temp.cleanup()

    def write_config(self, content):
        (self.root / "var.ini").write_text(content, encoding="utf-8")

    def test_missing_or_unrelated_config_returns_documented_defaults(self):
        self.assertEqual(
            logging_utils._read_logging_config(str(self.root / "missing.ini")),
            ("logs", 14, logging.DEBUG, logging.INFO, logging.INFO),
        )
        self.write_config("[credentials]\nurl=https://netbox.example\n")
        self.assertEqual(
            logging_utils._read_logging_config(str(self.root / "var.ini")),
            ("logs", 14, logging.DEBUG, logging.INFO, logging.INFO),
        )

    def test_invalid_backup_count_and_levels_fall_back_to_defaults(self):
        self.write_config("[logging]\nbackup_count=invalid\nroot_level=verbose\nfile_level=\nconsole_level=unknown\n")

        self.assertEqual(
            logging_utils._read_logging_config(str(self.root / "var.ini")),
            ("logs", 14, logging.DEBUG, logging.INFO, logging.INFO),
        )

    def test_valid_config_overrides_levels_retention_and_relative_log_directory(self):
        self.write_config(
            "[logging]\nlog_dir=custom-logs\nbackup_count=3\n"
            "root_level=warning\nfile_level=debug\nconsole_level=error\n"
        )

        log_dir, backups, root_level, file_level, console_level = logging_utils._read_logging_config(
            str(self.root / "var.ini")
        )
        self.assertEqual((log_dir, backups, root_level, file_level, console_level),
                         ("custom-logs", 3, logging.WARNING, logging.DEBUG, logging.ERROR))

        logger = logging_utils.configure_logging(
            app_name="test-app", script_dir=str(self.root), logger_name=self.logger_name
        )

        self.assertIs(logger, self.logger)
        self.assertTrue((self.root / "custom-logs").is_dir())
        file_handlers = [handler for handler in logger.handlers if isinstance(handler, TimedRotatingFileHandler)]
        console_handlers = [
            handler for handler in logger.handlers
            if isinstance(handler, logging.StreamHandler) and not isinstance(handler, TimedRotatingFileHandler)
        ]
        self.assertEqual(len(file_handlers), 2)
        self.assertEqual(len(console_handlers), 1)
        self.assertEqual(logger.level, logging.WARNING)
        self.assertEqual(sorted(handler.level for handler in file_handlers), [logging.DEBUG, logging.ERROR])
        self.assertEqual(console_handlers[0].level, logging.ERROR)
        self.assertTrue(any(handler.baseFilename.endswith("test-app.log") for handler in file_handlers))
        self.assertTrue(any(handler.baseFilename.endswith("test-app.error.log") for handler in file_handlers))

    def test_absolute_log_directory_is_used_as_given(self):
        absolute_logs = self.root / "absolute-logs"
        self.write_config(f"[logging]\nlog_dir={absolute_logs}\n")

        logging_utils.configure_logging(
            app_name="absolute-app", script_dir=str(self.root), logger_name=self.logger_name
        )

        self.assertTrue(absolute_logs.is_dir())
        self.assertTrue(any(
            isinstance(handler, TimedRotatingFileHandler)
            and str(absolute_logs) in handler.baseFilename
            for handler in self.logger.handlers
        ))

    def test_repeated_configuration_does_not_duplicate_handlers(self):
        logging_utils.configure_logging(
            app_name="repeat-app", script_dir=str(self.root), logger_name=self.logger_name
        )
        first_count = len(self.logger.handlers)
        logging_utils.configure_logging(
            app_name="repeat-app", script_dir=str(self.root), logger_name=self.logger_name
        )

        self.assertEqual(first_count, 3)
        self.assertEqual(len(self.logger.handlers), first_count)


if __name__ == "__main__":
    unittest.main()
