import importlib.util
import json
import stat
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
        expected = ("postgres_volume", "backend_logs")
        complete = storage_usage.measurement(
            {name: (lambda: 10) for name in expected}, expected,
            "custom-project", "0" * 64, [],
            database_incarnation_id="00000000-0000-4000-8000-000000000001",
            persistent_inventory="1" * 64,
            covered_growth_watermark=25,
        )
        self.assertEqual(complete["completeness"], "complete")
        self.assertEqual(complete["observed_allocated_bytes"], 20)
        self.assertEqual(complete["coverage"]["measured_sources"], 2)
        self.assertEqual(complete["project_name"], "custom-project")
        self.assertEqual(complete["covered_growth_watermark"], 25)
        self.assertEqual(
            complete["database_incarnation_id"],
            "00000000-0000-4000-8000-000000000001",
        )

        partial = storage_usage.measurement(
            {expected[0]: lambda: 10, expected[1]: self.unavailable},
            expected, "custom-project", "0" * 64, [],
        )
        self.assertEqual(partial["completeness"], "partial")
        self.assertEqual(partial["observed_allocated_bytes"], 10)
        self.assertNotIn("covered_growth_watermark", partial)

        unavailable = storage_usage.measurement(
            {name: self.unavailable for name in expected},
            expected, "custom-project", "0" * 64, [],
        )
        self.assertEqual(unavailable["completeness"], "unavailable")
        self.assertIsNone(unavailable["observed_allocated_bytes"])

        invalid = storage_usage.measurement(
            {expected[0]: lambda: -1, expected[1]: self.unavailable},
            expected, "custom-project", "0" * 64, [],
        )
        self.assertEqual(invalid["completeness"], "invalid")
        self.assertIsNone(invalid["observed_allocated_bytes"])

    def test_missing_storage_identity_inputs_emit_recoverable_collector_payloads(self):
        expected = ("postgres_volume", "backend_logs")
        database_identity = "00000000-0000-4000-8000-000000000001"
        inventory_identity = "a" * 64
        complete_identity = storage_usage.docker_storage_identity(
            "custom-project",
            ["project_data"],
            expected,
            database_identity,
            inventory_identity,
        )

        for missing in ("database", "inventory", "both"):
            with self.subTest(missing=missing):
                database = None if missing in {"database", "both"} else database_identity
                inventory = None if missing in {"inventory", "both"} else inventory_identity
                composite = storage_usage.docker_storage_identity(
                    "custom-project",
                    ["project_data"],
                    expected,
                    database or "unavailable",
                    inventory or "unavailable",
                )
                payload = storage_usage.measurement(
                    {name: (lambda: 10) for name in expected},
                    expected,
                    "custom-project",
                    composite,
                    ["storage identity input is temporarily unavailable"],
                    database_incarnation_id=database,
                    persistent_inventory=inventory,
                )

                self.assertEqual(payload["completeness"], "partial")
                self.assertEqual(payload["coverage"]["status"], "partial")
                self.assertEqual(payload["coverage"]["inventory_status"], "partial")
                self.assertEqual(
                    payload["unavailable_sources"]["compose_inventory"],
                    "persistent mount inventory is incomplete",
                )
                self.assertNotIn("compose_inventory", payload["invalid_sources"])
                self.assertNotEqual(payload["storage_identity"], complete_identity)
                self.assertNotIn("covered_growth_watermark", payload)

    def test_collect_snapshot_classifies_unavailable_and_changed_inventory(self):
        project = "custom-project"
        database_identity = "00000000-0000-4000-8000-000000000001"
        inventory_identity = "a" * 64
        container = {
            "Id": "postgres-container",
            "State": {"Running": True},
        }
        source = "volume_1234567890abcdef"
        expected = (source,)
        mounts = {
            "persistent": [
                {
                    "source": source,
                    "kind": "volume",
                    "service": "postgres",
                    "target": "/var/lib/postgresql",
                }
            ],
            "ram_backed": [],
            "excluded": [],
            "unexpected_persistent": [],
        }
        plan = (
            expected,
            {source: lambda: 10},
            mounts,
            [],
            ["storage-volume"],
            {"postgres": [container]},
            {},
            {"storage-volume": {"Name": "storage-volume"}},
        )
        config = {
            "name": project,
            "services": {
                "postgres": {"volumes": [], "tmpfs": []},
                "backend": {"volumes": [], "tmpfs": []},
            },
        }
        baseline = {
            "database_incarnation_id": database_identity,
            "committed_growth_watermark": 42,
        }
        available = {
            "status": "available",
            "bytes": 1_000_000,
            "covered_volumes": 1,
            "expected_volumes": 1,
            "unavailable_sources": {},
        }
        diagnostics = {
            "bytes": {},
            "unavailable": {},
            "invalid": {},
            "estimates": {},
        }

        def collect(output, inventory_results):
            args = SimpleNamespace(
                env_file=Path("test.env"),
                project_name=project,
                compose_override=[],
                output=output,
                classify=False,
                reconcile_legacy_identity=False,
            )
            with (
                patch.object(
                    storage_usage,
                    "compose_configuration",
                    return_value=(config, project),
                ),
                patch.object(
                    storage_usage,
                    "inspect_containers",
                    return_value=[container],
                ),
                patch.object(
                    storage_usage,
                    "build_plan",
                    side_effect=[
                        plan[:3] + (list(plan[3]),) + plan[4:],
                        plan[:3] + (list(plan[3]),) + plan[4:],
                    ],
                ),
                patch.object(
                    storage_usage,
                    "persistent_inventory_identity",
                    side_effect=inventory_results,
                ),
                patch.object(
                    storage_usage,
                    "storage_measurement_baseline",
                    side_effect=[baseline, baseline],
                ),
                patch.object(storage_usage, "available_space", return_value=available),
                patch.object(storage_usage, "diagnostics", return_value=diagnostics),
                patch.object(
                    storage_usage,
                    "relation_growth",
                    return_value={"status": "baseline", "method": "test"},
                ),
                patch.object(storage_usage, "command", return_value="test-engine"),
            ):
                return storage_usage.collect_snapshot(args)

        with tempfile.TemporaryDirectory() as directory:
            partial_path = Path(directory) / "partial.json"
            partial = collect(
                partial_path,
                [
                    storage_usage.SourceUnavailable("volume inspect timed out"),
                    inventory_identity,
                ],
            )
            complete_identity = storage_usage.docker_storage_identity(
                project,
                ["storage-volume"],
                expected,
                database_identity,
                inventory_identity,
            )
            self.assertEqual(partial["completeness"], "partial")
            self.assertEqual(partial["coverage"]["inventory_status"], "partial")
            self.assertIn("compose_inventory", partial["unavailable_sources"])
            self.assertNotIn("compose_inventory", partial["invalid_sources"])
            self.assertNotIn("persistent_inventory_identity", partial)
            self.assertNotIn("covered_growth_watermark", partial)
            self.assertFalse(partial["legacy_identity_reconciliation"])
            self.assertNotEqual(partial["storage_identity"], complete_identity)

            changed_path = Path(directory) / "changed.json"
            changed = collect(changed_path, ["b" * 64, "c" * 64])
            self.assertEqual(changed["completeness"], "invalid")
            self.assertIn("compose_inventory", changed["invalid_sources"])
            self.assertNotIn("compose_inventory", changed["unavailable_sources"])

    def test_collect_snapshot_does_not_trust_a_subset_missing_an_orphan_volume(self):
        project = "custom-project"
        database_identity = "00000000-0000-4000-8000-000000000001"
        attached_name = "attached-volume"
        orphan_name = "orphan-volume"
        attached_source = storage_usage.mount_source_id("volume", attached_name)
        orphan_source = storage_usage.mount_source_id("volume", orphan_name)
        expected = (attached_source, orphan_source)
        container = {
            "Id": "postgres-container",
            "State": {"Running": True},
        }
        config = {
            "name": project,
            "services": {"postgres": {"volumes": [], "tmpfs": []}},
        }
        mounts = {
            "persistent": [
                {
                    "source": attached_source,
                    "kind": "volume",
                    "service": "postgres",
                    "target": "/var/lib/postgresql",
                },
                {
                    "source": orphan_source,
                    "kind": "orphan_volume",
                    "service": "",
                    "target": "",
                },
            ],
            "ram_backed": [],
            "excluded": [],
            "unexpected_persistent": [],
        }

        def volume(name):
            return {
                "Name": name,
                "CreatedAt": "2026-12-25T00:00:00Z",
                "Driver": "local",
                "Scope": "local",
                "Mountpoint": f"/var/lib/docker/volumes/{name}/_data",
                "Options": {},
                "Labels": {},
            }

        def make_plan(details, issues, orphan_reader):
            readers = {
                attached_source: lambda: 10,
                orphan_source: orphan_reader,
            }
            return (
                expected,
                readers,
                mounts,
                issues,
                [attached_name, orphan_name],
                {"postgres": [container]},
                {},
                details,
            )

        incomplete_plan = make_plan(
            {attached_name: volume(attached_name), orphan_name: None},
            ["A project volume could not be inspected"],
            self.unavailable,
        )
        complete_plan = make_plan(
            {
                attached_name: volume(attached_name),
                orphan_name: volume(orphan_name),
            },
            [],
            lambda: 10,
        )
        baseline = {
            "database_incarnation_id": database_identity,
            "committed_growth_watermark": 42,
        }
        available = {
            "status": "available",
            "bytes": 1_000_000,
            "covered_volumes": 2,
            "expected_volumes": 2,
            "unavailable_sources": {},
        }
        diagnostics = {"bytes": {}, "unavailable": {}, "invalid": {}, "estimates": {}}
        args = SimpleNamespace(
            env_file=Path("test.env"),
            project_name=project,
            compose_override=[],
            output=None,
            classify=False,
            reconcile_legacy_identity=False,
        )

        with tempfile.TemporaryDirectory() as directory:
            args.output = Path(directory) / "measurement.json"
            with (
                patch.object(
                    storage_usage,
                    "compose_configuration",
                    return_value=(config, project),
                ),
                patch.object(
                    storage_usage,
                    "inspect_containers",
                    return_value=[container],
                ),
                patch.object(
                    storage_usage,
                    "build_plan",
                    side_effect=[incomplete_plan, incomplete_plan, complete_plan, complete_plan],
                ),
                patch.object(
                    storage_usage,
                    "storage_measurement_baseline",
                    side_effect=[baseline, baseline, baseline, baseline],
                ),
                patch.object(storage_usage, "available_space", return_value=available),
                patch.object(storage_usage, "diagnostics", return_value=diagnostics),
                patch.object(
                    storage_usage,
                    "relation_growth",
                    return_value={"status": "baseline", "method": "test"},
                ),
                patch.object(storage_usage, "command", return_value="test-engine"),
            ):
                partial = storage_usage.collect_snapshot(args)
                complete = storage_usage.collect_snapshot(args)

        complete_inventory_identity = storage_usage.persistent_inventory_identity(
            mounts,
            {
                attached_name: volume(attached_name),
                orphan_name: volume(orphan_name),
            },
        )
        with self.assertRaises(storage_usage.SourceUnavailable):
            storage_usage.persistent_inventory_identity(
                mounts,
                {attached_name: volume(attached_name), orphan_name: None},
            )
        with self.assertRaises(storage_usage.InvalidMeasurement):
            storage_usage.persistent_inventory_identity(
                mounts,
                {
                    attached_name: volume(attached_name),
                    orphan_name: {**volume(orphan_name), "Name": "foreign-volume"},
                },
            )
        with self.assertRaises(storage_usage.InvalidMeasurement):
            storage_usage.persistent_inventory_identity(
                mounts,
                {
                    attached_name: volume(attached_name),
                    orphan_name: {**volume(orphan_name), "Options": []},
                },
            )
        complete_composite_identity = storage_usage.docker_storage_identity(
            project,
            [attached_name, orphan_name],
            expected,
            database_identity,
            complete_inventory_identity,
        )
        self.assertEqual(partial["completeness"], "partial")
        self.assertEqual(partial["coverage"]["inventory_status"], "partial")
        self.assertIn("compose_inventory", partial["unavailable_sources"])
        self.assertNotIn("compose_inventory", partial["invalid_sources"])
        self.assertNotIn("persistent_inventory_identity", partial)
        self.assertNotIn("covered_growth_watermark", partial)
        self.assertNotEqual(partial["storage_identity"], complete_composite_identity)
        self.assertEqual(complete["completeness"], "complete")
        self.assertEqual(
            complete["persistent_inventory_identity"], complete_inventory_identity
        )
        self.assertEqual(complete["storage_identity"], complete_composite_identity)

    def test_inventory_unavailable_and_verified_change_are_exclusive(self):
        expected = ("postgres_volume",)
        payload = storage_usage.measurement(
            {expected[0]: lambda: 10},
            expected,
            "custom-project",
            "0" * 64,
            [],
            database_incarnation_id="00000000-0000-4000-8000-000000000001",
            persistent_inventory="1" * 64,
            covered_growth_watermark=25,
        )
        storage_usage.mark_inventory_unavailable(payload, "inventory query timed out")
        self.assertIn("compose_inventory", payload["unavailable_sources"])
        self.assertNotIn("compose_inventory", payload["invalid_sources"])
        self.assertEqual(payload["completeness"], "partial")
        self.assertEqual(payload["coverage"]["status"], "partial")
        self.assertNotIn("covered_growth_watermark", payload)

        storage_usage.mark_inventory_invalid(payload, "inventory changed during scan")
        self.assertNotIn("compose_inventory", payload["unavailable_sources"])
        self.assertIn("compose_inventory", payload["invalid_sources"])
        self.assertEqual(payload["completeness"], "invalid")
        self.assertEqual(payload["coverage"]["status"], "invalid")

        conflicting = storage_usage.measurement(
            {
                "postgres_volume": lambda: 10,
                "unexpected_source": lambda: 5,
            },
            expected,
            "custom-project",
            "0" * 64,
            ["inventory query timed out"],
        )
        self.assertIn("compose_inventory", conflicting["invalid_sources"])
        self.assertNotIn("compose_inventory", conflicting["unavailable_sources"])

    def test_explicit_identity_reconciliation_requires_complete_evidence(self):
        expected = ("postgres_volume",)
        common = dict(
            database_incarnation_id="00000000-0000-4000-8000-000000000001",
            persistent_inventory="1" * 64,
            covered_growth_watermark=25,
            legacy_identity_reconciliation=True,
        )
        complete = storage_usage.measurement(
            {expected[0]: lambda: 10}, expected,
            "custom-project", "0" * 64, [], **common,
        )
        self.assertEqual(complete["completeness"], "complete")
        self.assertTrue(complete["legacy_identity_reconciliation"])

        partial = storage_usage.measurement(
            {expected[0]: lambda: 10}, expected,
            "custom-project", "0" * 64,
            ["another expected source was unavailable"],
            **common,
        )
        self.assertEqual(partial["completeness"], "partial")
        self.assertNotIn("legacy_identity_reconciliation", partial)

    def test_unavailable_inventory_downgrades_complete_physical_sources(self):
        expected = ("postgres_volume",)
        result = storage_usage.measurement(
            {expected[0]: lambda: 10}, expected,
            "toolycity", "0" * 64, ["orphan volume inventory inaccessible"],
        )
        self.assertEqual(result["completeness"], "partial")
        self.assertEqual(result["coverage"]["inventory_status"], "partial")
        self.assertIn("compose_inventory", result["unavailable_sources"])

    def test_total_overflow_is_invalid(self):
        expected = ("postgres_volume", "kafka_volume")
        readers = {name: (lambda: storage_usage.LONG_MAX) for name in expected}
        result = storage_usage.measurement(
            readers, expected, "toolycity", "0" * 64, [],
        )
        self.assertEqual(result["completeness"], "invalid")
        self.assertIsNone(result["observed_allocated_bytes"])
        self.assertIn("observed_allocated_bytes", result["invalid_sources"])

    def test_service_allocations_conservatively_count_shared_mounts(self):
        result = storage_usage.measurement(
            {"postgres_volume": lambda: 10, "kafka_volume": lambda: 7},
            ("postgres_volume", "kafka_volume"),
            "toolycity",
            "0" * 64,
            [],
            {
                "postgres_volume": ["postgres"],
                "kafka_volume": ["postgres", "kafka"],
            },
        )
        self.assertEqual(result["allocated_bytes_by_service"]["postgres"], 17)
        self.assertEqual(result["allocated_bytes_by_service"]["kafka"], 7)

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

    def test_stopped_container_log_path_is_measured_from_inspect_data(self):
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

            with patch.object(Path, "stat", fake_stat):
                observed = storage_usage.allocated_logs(
                    [{"LogPath": str(log)}], set()
                )
            self.assertEqual(observed, 4 * 512)

    def test_inaccessible_log_path_is_unavailable(self):
        with patch.object(Path, "is_file", return_value=False):
            with self.assertRaises(storage_usage.SourceUnavailable):
                storage_usage.allocated_log_path(Path("inaccessible-log"), set())

    def test_inaccessible_engine_logs_use_privileged_metadata_reader(self):
        container_id = "a" * 64
        path = Path("/var/lib/docker/containers") / container_id / f"{container_id}-json.log"
        seen = set()
        with (
            patch.object(
                storage_usage,
                "_engine_log_entries",
                side_effect=PermissionError,
            ),
            patch.object(
                storage_usage,
                "_privileged_engine_log_entries",
                return_value=[((1, 2), 3)],
            ) as privileged,
        ):
            self.assertEqual(
                storage_usage.allocated_log_path(path, seen),
                3 * 512,
            )
        privileged.assert_called_once_with(path)
        self.assertIn((1, 2), seen)

    def test_privileged_log_metadata_is_limited_to_canonical_docker_paths(self):
        path = Path("/tmp/other-project.log")
        with patch.object(storage_usage, "command") as run_command:
            with self.assertRaises(storage_usage.SourceUnavailable):
                storage_usage._privileged_engine_log_entries(path)
        run_command.assert_not_called()

    def test_privileged_log_metadata_parses_only_allocated_block_fields(self):
        container_id = "b" * 64
        path = (
            Path(Path.cwd().anchor)
            / "var"
            / "lib"
            / "docker"
            / "containers"
            / container_id
            / f"{container_id}-json.log"
        )
        output = f"{path.name}|8|10|4\n{path.name}.1|8|11|6"
        with patch.object(storage_usage, "command", return_value=output) as run_command:
            entries = storage_usage._privileged_engine_log_entries(path)
        self.assertEqual(entries, [((8, 10), 4), ((8, 11), 6)])
        self.assertEqual(run_command.call_args.args[:3], ("sudo", "-n", "find"))

    def test_docker_desktop_host_path_matches_the_windows_configuration_path(self):
        configured = (
            r"C:\Users\runner\ToolyCity\infrastructure\docker\postgres"
            r"\20-toolycity-roles.sh"
        )
        docker_reported = (
            "/run/desktop/mnt/host/c/Users/runner/ToolyCity/"
            "infrastructure/docker/postgres/20-toolycity-roles.sh"
        )
        self.assertEqual(
            storage_usage.normalized_host_path(configured),
            storage_usage.normalized_host_path(docker_reported),
        )
        with patch.object(
            storage_usage,
            "KNOWN_CONFIGURATION_BIND",
            (
                "postgres",
                "/docker-entrypoint-initdb.d/20-toolycity-roles.sh",
                Path(configured),
            ),
        ):
            self.assertTrue(
                storage_usage.is_known_configuration_bind(
                    "postgres",
                    "/docker-entrypoint-initdb.d/20-toolycity-roles.sh",
                    docker_reported,
                    True,
                )
            )

    def test_docker_desktop_host_path_stays_inside_collector_storage_scope(self):
        with patch.object(
            storage_usage, "ROOT", Path(r"C:\Users\runner\ToolyCity")
        ):
            self.assertTrue(
                storage_usage.is_collector_storage_path(
                    "/run/desktop/mnt/host/c/Users/runner/ToolyCity/"
                    ".local/storage/measurement.json"
                )
            )
            self.assertFalse(
                storage_usage.is_collector_storage_path(
                    "/run/desktop/mnt/host/c/Users/runner/other/measurement.json"
                )
            )

    def test_bind_mount_counts_allocated_blocks_without_following_symlinks(self):
        with tempfile.TemporaryDirectory() as directory:
            path = Path(directory) / "snapshot.json"
            path.write_text("data")
            fake = SimpleNamespace(st_dev=1, st_ino=4, st_blocks=3, st_mode=stat.S_IFREG)
            with (
                patch.object(storage_usage.os, "lstat", return_value=fake),
                patch.object(storage_usage.os.path, "isdir", return_value=False),
            ):
                self.assertEqual(storage_usage.allocated_bind_path(path, set()), 1536)

    def test_bind_mount_counts_files_inside_a_nonempty_directory(self):
        with tempfile.TemporaryDirectory() as directory:
            root = Path(directory) / "storage"
            nested = root / "nested"
            nested.mkdir(parents=True)
            (root / "measurement.json").write_text("snapshot")
            (nested / "other.json").write_text("other")
            real_lstat = storage_usage.os.lstat

            def fake_lstat(path):
                details = real_lstat(path)
                return SimpleNamespace(
                    st_dev=details.st_dev,
                    st_ino=details.st_ino,
                    st_blocks=2,
                    st_mode=details.st_mode,
                )

            with patch.object(storage_usage.os, "lstat", side_effect=fake_lstat):
                measured = storage_usage.allocated_bind_path(root, set())
        self.assertEqual(measured, 4 * 2 * 512)

    def test_compose_tmpfs_size_is_recorded_as_ram(self):
        parsed = storage_usage.parse_tmpfs_entry(
            "backend", "/tmp:size=16m,mode=1777,noexec"
        )
        self.assertEqual(parsed["target"], "/tmp")
        self.assertEqual(parsed["limit_bytes"], 16 * 1024 * 1024)
        self.assertIsNone(storage_usage.parse_size("unbounded"))

    def test_image_declared_persistent_volume_is_included_and_reported(self):
        container = {
            "Id": "container-id",
            "Config": {"Labels": {
                "com.docker.compose.project": "custom-project",
                "com.docker.compose.service": "kafka",
            }},
            "State": {"Running": True},
            "Mounts": [{
                "Type": "volume",
                "Name": "anonymous-volume",
                "Destination": "/mnt/shared/config",
            }],
        }
        responses = {
            ("docker", "volume", "ls", "-q", "--filter",
             "label=com.docker.compose.project=custom-project"): "",
            ("docker", "volume", "inspect", "anonymous-volume"): '[{"Name":"anonymous-volume","Labels":{}}]',
        }

        def fake_command(*args, **_kwargs):
            return responses[args]

        with patch.object(storage_usage, "command", fake_command):
            expected, _readers, inventory, issues, *_ = storage_usage.build_plan(
                ["docker", "compose"],
                {"services": {"kafka": {"volumes": [], "tmpfs": []}}},
                "custom-project",
                [container],
            )

        source = storage_usage.mount_source_id("volume", "anonymous-volume")
        self.assertIn(source, expected)
        self.assertEqual(issues, [])
        self.assertIn(
            source,
            {item["source"] for item in inventory["persistent"]},
        )
        self.assertFalse(
            any(item["kind"] == "orphan_volume" for item in inventory["persistent"])
        )
        self.assertIn(
            {"source": source, "kind": "image_declared_volume", "service": "kafka", "target": "/mnt/shared/config"},
            inventory["unexpected_persistent"],
        )

    def test_storage_identity_survives_container_recreation(self):
        first = storage_usage.docker_storage_identity(
            "custom-project", ["project_data"],
            ("volume_123", "writable_backend"),
            "00000000-0000-4000-8000-000000000001", "a" * 64,
        )
        recreated = storage_usage.docker_storage_identity(
            "custom-project", ["project_data"],
            ("volume_123", "writable_backend"),
            "00000000-0000-4000-8000-000000000001", "a" * 64,
        )
        replaced_database = storage_usage.docker_storage_identity(
            "custom-project", ["project_data"],
            ("volume_123", "writable_backend"),
            "00000000-0000-4000-8000-000000000002", "a" * 64,
        )
        replaced_inventory = storage_usage.docker_storage_identity(
            "custom-project", ["project_data"],
            ("volume_123", "writable_backend"),
            "00000000-0000-4000-8000-000000000001", "b" * 64,
        )
        self.assertEqual(len(first), 64)
        self.assertEqual(first, recreated)
        self.assertNotEqual(first, replaced_database)
        self.assertNotEqual(first, replaced_inventory)

        with patch.object(storage_usage, "command", return_value="docker-engine"):
            scan_one = storage_usage.docker_scan_identity(
                "custom-project", [{"Id": "container-one"}],
                ("volume_123", "writable_backend"), "a" * 64,
            )
            scan_two = storage_usage.docker_scan_identity(
                "custom-project", [{"Id": "container-two"}],
                ("volume_123", "writable_backend"), "a" * 64,
            )
        self.assertNotEqual(scan_one, scan_two)

    def test_storage_baseline_uses_read_only_database_function_without_password_args(self):
        container = {"Id": "postgres-container"}
        output = "toolycity:00000000-0000-4000-8000-000000000001:42"
        with patch.object(storage_usage, "command", return_value=output) as run:
            baseline = storage_usage.storage_measurement_baseline(
                container, "toolycity"
            )
        self.assertEqual(baseline["committed_growth_watermark"], 42)
        self.assertEqual(
            baseline["database_incarnation_id"],
            "00000000-0000-4000-8000-000000000001",
        )
        self.assertNotIn("fake-secret-value", " ".join(run.call_args.args))
        self.assertIn("read_storage_measurement_baseline", " ".join(run.call_args.args))

    def test_baseline_rejects_wrong_project_and_invalid_database_identity(self):
        with patch.object(
            storage_usage, "command", return_value="other:00000000-0000-4000-8000-000000000001:1"
        ):
            with self.assertRaises(storage_usage.InvalidMeasurement):
                storage_usage.storage_measurement_baseline({"Id": "pg"}, "toolycity")
        with patch.object(
            storage_usage, "command", return_value="toolycity:not-a-uuid:1"
        ):
            with self.assertRaises(storage_usage.InvalidMeasurement):
                storage_usage.storage_measurement_baseline({"Id": "pg"}, "toolycity")

    def test_backend_classification_uses_verified_custom_project_image_id(self):
        image_id = "sha256:" + ("a" * 64)
        config = {"services": {"backend": {"image": "custom-project-app:local"}}}
        container = {
            "Image": image_id,
            "Config": {
                "Image": "custom-project-app:local",
                "Labels": {
                    "com.docker.compose.project": "custom-project",
                    "com.docker.compose.service": "backend",
                },
            },
        }
        with patch.object(storage_usage, "command", return_value=image_id) as run:
            observed = storage_usage.resolve_backend_image(
                [], config, "custom-project", {"backend": [container]}
            )
        self.assertEqual(observed, image_id)
        run.assert_called_once_with(
            "docker", "image", "inspect", "--format", "{{.Id}}",
            "custom-project-app:local",
        )

    def test_backend_classification_rejects_stale_and_missing_images(self):
        config = {"services": {"backend": {"image": "project-app:local"}}}
        container = {
            "Image": "sha256:" + ("b" * 64),
            "Config": {
                "Image": "project-app:local",
                "Labels": {
                    "com.docker.compose.project": "project",
                    "com.docker.compose.service": "backend",
                },
            },
        }
        with patch.object(
            storage_usage, "command", return_value="sha256:" + ("a" * 64)
        ):
            with self.assertRaises(storage_usage.InvalidMeasurement):
                storage_usage.resolve_backend_image([], config, "project", {"backend": [container]})
        with self.assertRaises(storage_usage.SourceUnavailable):
            storage_usage.resolve_backend_image([], config, "project", {"backend": []})

    def test_classification_failure_does_not_expose_command_output(self):
        failure = SimpleNamespace(returncode=1, stdout="", stderr="private-value")
        with patch.object(storage_usage.subprocess, "run", return_value=failure):
            with self.assertRaises(storage_usage.SourceUnavailable) as error:
                storage_usage.classify_with_image(
                    "sha256:" + ("a" * 64), {"schema": storage_usage.SCHEMA}
                )
        self.assertNotIn("private-value", str(error.exception))

    def test_snapshot_is_bounded_and_atomically_replaced(self):
        with tempfile.TemporaryDirectory() as directory:
            output = Path(directory) / "measurement.json"
            storage_usage.publish_snapshot(output, {"schema": storage_usage.SCHEMA})
            self.assertIn(storage_usage.SCHEMA, output.read_text())
            if storage_usage.os.name != "nt":
                self.assertEqual(stat.S_IMODE(output.stat().st_mode), 0o644)
                output.chmod(0o640)
                storage_usage.publish_snapshot(
                    output, {"schema": storage_usage.SCHEMA}
                )
                self.assertEqual(stat.S_IMODE(output.stat().st_mode), 0o640)
            self.assertEqual(list(Path(directory).glob(".measurement-*.tmp")), [])
            with self.assertRaises(storage_usage.InvalidMeasurement):
                storage_usage.publish_snapshot(
                    output, {"payload": "x" * storage_usage.MAX_SNAPSHOT_BYTES}
                )

    def test_snapshot_publication_failure_preserves_existing_file_and_permissions(self):
        with tempfile.TemporaryDirectory() as directory:
            output = Path(directory) / "measurement.json"
            output.write_text('{"previous":true}\n')
            if storage_usage.os.name != "nt":
                output.chmod(0o640)
            with patch.object(
                storage_usage.os,
                "replace",
                side_effect=OSError(13, "permission denied"),
            ):
                with self.assertRaises(storage_usage.SourceUnavailable) as error:
                    storage_usage.publish_snapshot(
                        output, {"schema": storage_usage.SCHEMA}
                    )

            self.assertIn("replace snapshot (errno=13)", str(error.exception))
            self.assertEqual(output.read_text(), '{"previous":true}\n')
            if storage_usage.os.name != "nt":
                self.assertEqual(stat.S_IMODE(output.stat().st_mode), 0o640)
            self.assertEqual(list(Path(directory).glob(".measurement-*.tmp")), [])

    def test_one_shot_mode_remains_the_default(self):
        with patch.object(storage_usage, "collect_once") as collect:
            self.assertEqual(storage_usage.main([]), 0)
        collect.assert_called_once()

    def test_watch_mode_runs_foreground_and_stops_cleanly(self):
        with patch.object(storage_usage, "collect_once") as collect, patch.object(
            storage_usage, "_wait_for_refresh", side_effect=KeyboardInterrupt
        ) as wait:
            self.assertEqual(
                storage_usage.main(["--watch", "--interval-seconds", "180"]),
                0,
            )
        collect.assert_called_once()
        self.assertEqual(wait.call_count, 1)
        self.assertGreaterEqual(wait.call_args.args[0], 179)
        self.assertLessEqual(wait.call_args.args[0], 180)

    def test_watch_mode_keeps_running_after_a_bounded_failure(self):
        with patch.object(
            storage_usage,
            "collect_once",
            side_effect=[storage_usage.SourceUnavailable("unavailable"), None],
        ) as collect, patch.object(
            storage_usage, "_wait_for_refresh", side_effect=[None, KeyboardInterrupt]
        ):
            self.assertEqual(
                storage_usage.main(["--watch", "--interval-seconds", "180"]),
                0,
            )
        self.assertEqual(collect.call_count, 2)

    def test_watch_interval_must_leave_room_for_collection(self):
        with patch.object(storage_usage, "collect_once") as collect:
            with self.assertRaises(SystemExit) as error:
                storage_usage.main(["--watch", "--interval-seconds", "120"])
        self.assertEqual(error.exception.code, 2)
        collect.assert_not_called()

    def test_missing_volume_and_command_failure_remain_unavailable(self):
        with patch.object(
            storage_usage,
            "command",
            side_effect=subprocess.CalledProcessError(1, "du"),
        ):
            result = storage_usage.measurement(
                {"postgres_volume": lambda: storage_usage.allocated_directory(
                    "container-id", "/var/lib/postgresql"
                )},
                ("postgres_volume",), "toolycity", "0" * 64, [],
            )
        self.assertEqual(result["completeness"], "unavailable")
        self.assertIsNone(result["observed_allocated_bytes"])

    @staticmethod
    def unavailable():
        raise storage_usage.SourceUnavailable("not measured")


if __name__ == "__main__":
    unittest.main()
