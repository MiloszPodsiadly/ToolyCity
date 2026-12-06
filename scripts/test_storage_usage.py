import importlib.util
import subprocess
import sys
import tempfile
import unittest
from pathlib import Path
from types import SimpleNamespace
from unittest.mock import patch

SCRIPT = Path(__file__).with_name("storage-usage.py")
SPEC = importlib.util.spec_from_file_location("storage_usage", SCRIPT)
storage_usage = importlib.util.module_from_spec(SPEC)
sys.modules[SPEC.name] = storage_usage
SPEC.loader.exec_module(storage_usage)


class StorageMeasurementTests(unittest.TestCase):
    def test_complete_partial_unavailable_and_invalid_sources(self):
        complete = storage_usage.measurement({
            name: (lambda: 10) for name in storage_usage.EXPECTED_SOURCES
        })
        self.assertEqual(complete["completeness"], "complete")
        self.assertEqual(complete["observed_allocated_bytes"], 70)

        partial = storage_usage.measurement({
            storage_usage.EXPECTED_SOURCES[0]: lambda: 10,
            **{
                name: self.unavailable
                for name in storage_usage.EXPECTED_SOURCES[1:]
            },
        })
        self.assertEqual(partial["completeness"], "partial")
        self.assertEqual(partial["observed_allocated_bytes"], 10)

        unavailable = storage_usage.measurement({
            name: self.unavailable for name in storage_usage.EXPECTED_SOURCES
        })
        self.assertEqual(unavailable["completeness"], "unavailable")
        self.assertIsNone(unavailable["observed_allocated_bytes"])

        invalid = storage_usage.measurement({
            storage_usage.EXPECTED_SOURCES[0]: lambda: -1,
            **{
                name: self.unavailable
                for name in storage_usage.EXPECTED_SOURCES[1:]
            },
        })
        self.assertEqual(invalid["completeness"], "invalid")
        self.assertIsNone(invalid["observed_allocated_bytes"])

    def test_total_overflow_is_invalid(self):
        readers = {name: (lambda: storage_usage.LONG_MAX)
                   for name in storage_usage.EXPECTED_SOURCES}
        result = storage_usage.measurement(readers)
        self.assertEqual(result["completeness"], "invalid")
        self.assertIsNone(result["observed_allocated_bytes"])
        self.assertIn("observed_allocated_bytes", result["invalid_sources"])

    def test_rotated_logs_are_counted_once_by_allocated_blocks(self):
        with tempfile.TemporaryDirectory() as directory:
            main = Path(directory) / "container-json.log"
            rotated = Path(directory) / "container-json.log.1"
            another = Path(directory) / "container-json.log.2"
            for path in (main, rotated, another):
                path.write_text("x")

            real_stat = Path.stat

            def fake_stat(path, *args, **kwargs):
                actual = real_stat(path, *args, **kwargs)
                inode = 1 if path in (main, rotated) else 2
                blocks = 2 if inode == 1 else 3
                return SimpleNamespace(
                    st_dev=actual.st_dev,
                    st_ino=inode,
                    st_blocks=blocks,
                    st_mode=actual.st_mode,
                )

            with patch.object(Path, "stat", fake_stat):
                observed = storage_usage.allocated_log_path(main, set())
            self.assertEqual(observed, 5 * 512)

    def test_stopped_one_shot_container_logs_are_inspected(self):
        with tempfile.TemporaryDirectory() as directory:
            log = Path(directory) / "migrate-json.log"
            log.write_text("x")
            real_stat = Path.stat

            def fake_stat(path, *args, **kwargs):
                actual = real_stat(path, *args, **kwargs)
                return SimpleNamespace(
                    st_dev=actual.st_dev,
                    st_ino=7,
                    st_blocks=4,
                    st_mode=actual.st_mode,
                )

            def fake_command(*args, **kwargs):
                if args[-3:] == ("ps", "-aq", "migrate"):
                    return "stopped-container-id"
                if args[:2] == ("docker", "inspect"):
                    return str(log)
                raise AssertionError(args)

            with (
                patch.object(storage_usage, "command", fake_command),
                patch.object(Path, "stat", fake_stat),
            ):
                observed = storage_usage.allocated_logs(
                    ["docker", "compose"], "migrate"
                )
            self.assertEqual(observed, 4 * 512)

    def test_inaccessible_log_path_is_unavailable(self):
        path = Path("inaccessible-engine-log")
        with patch.object(Path, "is_file", return_value=False):
            with self.assertRaises(storage_usage.SourceUnavailable):
                storage_usage.allocated_log_path(path, set())

    def test_missing_volume_and_command_failure_remain_unavailable(self):
        with patch.object(
            storage_usage,
            "command",
            side_effect=subprocess.CalledProcessError(1, "du"),
        ):
            result = storage_usage.measurement({
                storage_usage.EXPECTED_SOURCES[0]: lambda: storage_usage.allocated_directory(
                    ["docker", "compose"], "postgres", "/var/lib/postgresql"
                ),
                **{
                    name: self.unavailable
                    for name in storage_usage.EXPECTED_SOURCES[1:]
                },
            })
        self.assertEqual(result["completeness"], "unavailable")
        self.assertIsNone(result["observed_allocated_bytes"])

    @staticmethod
    def unavailable():
        raise storage_usage.SourceUnavailable("not measured")


if __name__ == "__main__":
    unittest.main()
