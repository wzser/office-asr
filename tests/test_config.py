import json
import os
import tempfile
import unittest
from pathlib import Path
from unittest.mock import patch

from office_asr import __version__, cli, config


class ConfigTest(unittest.TestCase):
    def test_version(self):
        self.assertEqual(__version__, "0.2.0")
        path = Path(__file__).resolve().parents[1] / "pyproject.toml"
        self.assertIn('version = "%s"' % __version__, path.read_text(encoding="utf-8").splitlines())

    def test_stream_settings(self):
        defaults = config.Settings()
        self.assertEqual((defaults.stream_timeout_sec, defaults.reconnect_interval_sec), (5.0, 2.0))
        with tempfile.TemporaryDirectory() as tmp, patch.dict(os.environ, clear=True):
            path = Path(tmp) / "settings.json"
            path.write_text(json.dumps({"stream_timeout_sec": 7, "reconnect_interval_sec": 3.5}))
            settings, _ = config.load(path)
            self.assertEqual((settings.stream_timeout_sec, settings.reconnect_interval_sec), (7, 3.5))
            os.environ.update(OFFICE_ASR_STREAM_TIMEOUT_SEC="6.5", OFFICE_ASR_RECONNECT_INTERVAL_SEC="1.5")
            settings, sources = config.load(path)
            self.assertEqual((settings.stream_timeout_sec, settings.reconnect_interval_sec), (6.5, 1.5))
            self.assertIn("OFFICE_ASR_STREAM_TIMEOUT_SEC", sources["stream_timeout_sec"])
            args = cli.build_parser().parse_args(["run", "--config", str(path),
                                                  "--stream-timeout-sec", "4.5",
                                                  "--reconnect-interval-sec", "1"])
            settings, _ = cli._settings(args)
            self.assertEqual((settings.stream_timeout_sec, settings.reconnect_interval_sec), (4.5, 1))
