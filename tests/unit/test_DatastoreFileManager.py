"""Tests for `OutputManager` class."""

import json
import re
import shutil
from datetime import datetime
from pathlib import Path
from types import SimpleNamespace
from unittest.mock import patch

import pytest

from imap_db.model import File
from imap_mag.io import DatastoreFileAction, DatastoreFileManager
from imap_mag.io.file import (
    CalibrationLayerPathHandler,
    HKDecodedPathHandler,
    IFilePathHandler,
    SPICEPathHandler,
)
from mag_toolkit.calibration import LayerDataFormat
from tests.util.miscellaneous import (
    create_test_file,
    write_calibration_layer_pair,
)


def _manager(path: Path, disk_usage_threshold: float = 1.0) -> DatastoreFileManager:
    """Create a DatastoreFileManager with a minimal settings stub."""
    return DatastoreFileManager(
        SimpleNamespace(data_store=path, disk_usage_threshold=disk_usage_threshold)  # type: ignore[arg-type]
    )


def test_copy_new_file(capture_cli_logs, temp_folder_path):
    # Set up.
    manager = _manager(temp_folder_path)

    original_file = create_test_file(Path(f"{temp_folder_path}/some_test_file.txt"))

    # Exercise.
    manager.add_file(
        original_file,
        HKDecodedPathHandler(
            descriptor="pwr",
            content_date=datetime(2025, 5, 2),
            extension="txt",
        ),
    )

    # Verify.
    assert (
        f"Copied to {Path(f'{temp_folder_path}/hk/mag/l1/pwr/2025/05/imap_mag_l1_pwr_20250502_v001.txt')}."
        in capture_cli_logs.text
    )

    assert Path(
        f"{temp_folder_path}/hk/mag/l1/pwr/2025/05/imap_mag_l1_pwr_20250502_v001.txt"
    ).exists()


def test_copy_file_same_content(capture_cli_logs, temp_folder_path):
    # Set up.
    manager = _manager(temp_folder_path)

    original_file = create_test_file(
        Path(f"{temp_folder_path}/test_copy_file_same_content.txt"), "some content"
    )
    existing_file = create_test_file(
        Path(
            f"{temp_folder_path}/hk/mag/l1/pwr/2025/05/imap_mag_l1_pwr_20250502_v001.txt"
        ),
        "some content",
    )

    existing_modification_time = existing_file.stat().st_mtime

    # Exercise.
    manager.add_file(
        original_file,
        HKDecodedPathHandler(
            descriptor="pwr",
            content_date=datetime(2025, 5, 2),
            extension="txt",
        ),
    )

    # Verify.
    assert (
        f"File {Path(f'{temp_folder_path}/hk/mag/l1/pwr/2025/05/imap_mag_l1_pwr_20250502_v001.txt')} already exists and is the same - skip copy into datastore."
        in capture_cli_logs.text
    )

    assert not Path(
        f"{temp_folder_path}/hk/mag/l1/pwr/2025/05/imap_mag_l1_pwr_20250502_v002.txt"
    ).exists()
    assert existing_file.stat().st_mtime == existing_modification_time


def test_copy_file_second_existing_file_with_same_content(
    capture_cli_logs, temp_folder_path
):
    # Set up.
    manager = _manager(temp_folder_path)

    original_file = create_test_file(
        Path(
            f"{temp_folder_path}/test_copy_file_second_existing_file_with_same_content.txt"
        ),
        "some content",
    )
    existing_file = create_test_file(
        Path(
            f"{temp_folder_path}/hk/mag/l1/pwr/2025/05/imap_mag_l1_pwr_20250502_v002.txt"
        ),
        "some content",
    )
    create_test_file(
        Path(
            f"{temp_folder_path}/hk/mag/l1/pwr/2025/05/imap_mag_l1_pwr_20250502_v001.txt"
        )
    )

    existing_modification_time = existing_file.stat().st_mtime

    # Exercise.
    manager.add_file(
        original_file,
        HKDecodedPathHandler(
            descriptor="pwr",
            content_date=datetime(2025, 5, 2),
            extension="txt",
        ),
    )

    # Verify.
    assert (
        f"File {Path(f'{temp_folder_path}/hk/mag/l1/pwr/2025/05/imap_mag_l1_pwr_20250502_v001.txt')} already exists and is different. Increasing version to 2."
        in capture_cli_logs.text
    )
    assert (
        f"File {Path(f'{temp_folder_path}/hk/mag/l1/pwr/2025/05/imap_mag_l1_pwr_20250502_v002.txt')} already exists and is the same - skip copy into datastore."
        in capture_cli_logs.text
    )

    assert not Path(
        f"{temp_folder_path}/hk/mag/l1/pwr/2025/05/imap_mag_l1_pwr_20250502_v003.txt"
    ).exists()
    assert existing_file.stat().st_mtime == existing_modification_time


def test_copy_file_existing_versions(
    capture_cli_logs,
    temp_folder_path,
):
    # Set up.
    manager = _manager(temp_folder_path)

    original_file = create_test_file(
        Path(f"{temp_folder_path}/test_copy_file_existing_versions.txt"), "some content"
    )

    for version in range(1, 3):
        create_test_file(
            Path(
                f"{temp_folder_path}/hk/mag/l1/pwr/2025/05/imap_mag_l1_pwr_20250502_v{version:03}.txt"
            )
        )

    # Exercise.
    manager.add_file(
        original_file,
        HKDecodedPathHandler(
            descriptor="pwr",
            content_date=datetime(2025, 5, 2),
            extension="txt",
        ),
    )

    # Verify.
    for version in range(1, 3):
        assert (
            f"File {Path(f'{temp_folder_path}/hk/mag/l1/pwr/2025/05/imap_mag_l1_pwr_20250502_v{version:03}.txt')} already exists and is different. Increasing version to {version + 1}."
            in capture_cli_logs.text
        )

    assert Path(
        f"{temp_folder_path}/hk/mag/l1/pwr/2025/05/imap_mag_l1_pwr_20250502_v002.txt"
    ).exists()


def test_copy_file_forced_version(temp_folder_path):
    # Set up.
    manager = _manager(temp_folder_path)

    original_file = create_test_file(
        Path(f"{temp_folder_path}/test_copy_file_forced_version.txt")
    )

    # Exercise.
    manager.add_file(
        original_file,
        HKDecodedPathHandler(
            descriptor="pwr",
            content_date=datetime(2025, 5, 2),
            version=3,
            extension="txt",
        ),
    )

    # Verify.
    assert Path(
        f"{temp_folder_path}/hk/mag/l1/pwr/2025/05/imap_mag_l1_pwr_20250502_v003.txt"
    ).exists()


class CustomPathHandler(IFilePathHandler):
    def __init__(self, folder: str, name: str) -> None:
        self.folder = folder
        self.name = name

    def supports_sequencing(self) -> bool:
        return False

    def get_content_date_for_indexing(self) -> datetime | None:
        return None

    def get_folder_structure(self) -> str:
        return self.folder

    def get_filename(self) -> str:
        return self.name

    def add_metadata(self, metadata: dict) -> None:
        raise NotImplementedError()

    def get_metadata(self) -> dict | None:
        return None

    @classmethod
    def from_filename(cls, filename: str | Path) -> "CustomPathHandler | None":
        return None


def test_copy_file_same_origin_destination(temp_folder_path, caplog):
    # Set up.
    manager = _manager(temp_folder_path)

    original_file = create_test_file(
        Path(f"{temp_folder_path}/test_copy_file_same_origin_destination.txt")
    )

    original_mod_time = original_file.stat().st_mtime

    # Exercise.
    (new_file, _, _) = manager.add_file(
        original_file,
        CustomPathHandler(
            folder=temp_folder_path.as_posix(),
            name="test_copy_file_same_origin_destination.txt",
        ),
    )

    # Verify.
    assert original_file.exists() and new_file.exists()
    assert original_file.samefile(new_file)
    assert original_file.stat().st_mtime == original_mod_time

    assert "Source and destination files are the same" in caplog.text


def test_error_on_file_not_found(capture_cli_logs):
    # Set up.
    manager = _manager(Path("output"))

    original_file = Path("does_not/exist.right?")

    # Exercise and verify.
    with pytest.raises(
        FileNotFoundError, match=re.escape(f"File {original_file!s} does not exist.")
    ):
        manager.add_file(original_file, HKDecodedPathHandler())

    assert f"File {original_file} does not exist." in capture_cli_logs.text


# ── CalibrationLayerPathHandler deduplication (file-based datastore) ──────────


def test_calibration_layer_identical_content_deduplicates_to_existing_version(
    capture_cli_logs, temp_folder_path
):
    """If the companion CSV content matches an existing version, reuse that version."""
    date = datetime(2026, 1, 16)

    # Existing v001 pair already in datastore
    store_dir = temp_folder_path / "calibration" / "layers" / "2026" / "01"
    store_dir.mkdir(parents=True)
    write_calibration_layer_pair(store_dir, "quality-norm", date, 1, seed=0)

    # New run produces a work-folder pair also at v001 with identical CSV
    work_dir = temp_folder_path / "work"
    work_dir.mkdir()
    work_json, _ = write_calibration_layer_pair(
        work_dir, "quality-norm", date, 1, seed=0
    )

    manager = _manager(temp_folder_path)
    handler = CalibrationLayerPathHandler(
        descriptor="quality-norm",
        content_date=date,
        version=1,
        version_major=1,
    )

    (result_path, _, _) = manager.add_file(work_json, handler)

    assert result_path.name == "imap_mag_quality-norm-layer_20260116_v001.0001.json"
    assert handler.version == 1
    assert not (
        store_dir / "imap_mag_quality-norm-layer_20260116_v001.0002.json"
    ).exists()


def test_calibration_layer_different_content_bumps_to_v002(
    capture_cli_logs, temp_folder_path
):
    """If the companion CSV content differs from all existing versions, create v002."""
    date = datetime(2026, 1, 16)

    # Existing v001 pair with original content
    store_dir = temp_folder_path / "calibration" / "layers" / "2026" / "01"
    store_dir.mkdir(parents=True)
    write_calibration_layer_pair(store_dir, "quality-norm", date, 1, seed=0)

    # New run with different CSV content
    work_dir = temp_folder_path / "work"
    work_dir.mkdir()
    work_json, _ = write_calibration_layer_pair(
        work_dir, "quality-norm", date, 1, seed=1
    )

    manager = _manager(temp_folder_path)
    handler = CalibrationLayerPathHandler(
        descriptor="quality-norm",
        content_date=date,
        version=1,
        version_major=1,
    )

    (result_path, _, _) = manager.add_file(work_json, handler)

    assert result_path.name == "imap_mag_quality-norm-layer_20260116_v001.0002.json"
    assert handler.version == 2

    # JSON in datastore at v001.0002 must reference v001.0002 CSV
    saved = json.loads(result_path.read_text())
    assert saved["metadata"]["data_filename"] == (
        "imap_mag_quality-norm-layer-data_20260116_v001.0002.csv"
    )


def test_calibration_layer_csv_saved_at_matching_version(temp_folder_path):
    """The companion CSV is saved at the same version the JSON was bumped to."""
    date = datetime(2026, 1, 16)

    store_dir = temp_folder_path / "calibration" / "layers" / "2026" / "01"
    store_dir.mkdir(parents=True)
    write_calibration_layer_pair(store_dir, "quality-norm", date, 1, seed=0)

    work_dir = temp_folder_path / "work"
    work_dir.mkdir()
    work_json, work_csv = write_calibration_layer_pair(
        work_dir, "quality-norm", date, 1, seed=1
    )

    manager = _manager(temp_folder_path)
    json_handler = CalibrationLayerPathHandler(
        descriptor="quality-norm",
        content_date=date,
        version=1,
        version_major=1,
    )
    manager.add_file(work_json, json_handler)

    csv_handler = json_handler.create_new_datafile_handler(
        LayerDataFormat.CSV
    )  # version now 2
    (csv_result, _, overwrite) = manager.add_file(work_csv, csv_handler)

    assert csv_result.name == "imap_mag_quality-norm-layer-data_20260116_v001.0002.csv"
    assert csv_result.read_bytes() == work_csv.read_bytes()
    assert overwrite is False


def test_allow_overwrite_replaces_same_version(temp_folder_path):
    """allow_overwrite=True writes new content at the exact requested version."""
    date = datetime(2026, 1, 16)

    store_dir = temp_folder_path / "calibration" / "layers" / "2026" / "01"
    store_dir.mkdir(parents=True)
    write_calibration_layer_pair(store_dir, "quality-norm", date, 3, seed=0)
    existing_json = store_dir / "imap_mag_quality-norm-layer_20260116_v001.0003.json"
    import hashlib

    original_digest = hashlib.md5(existing_json.read_bytes()).hexdigest()

    work_dir = temp_folder_path / "work"
    work_dir.mkdir()
    work_json, _ = write_calibration_layer_pair(
        work_dir, "quality-norm", date, 3, seed=99
    )

    manager = _manager(temp_folder_path)
    handler = CalibrationLayerPathHandler(
        descriptor="quality-norm",
        content_date=date,
        version=3,
        version_major=1,
    )
    handler.versioning_mode = handler.VersionMode.USER_OVERRIDE

    (result_path, _, overwrite) = manager.add_file(work_json, handler)

    assert result_path.name == "imap_mag_quality-norm-layer_20260116_v001.0003.json"
    # Content replaced — hash differs because the seed (and thus timestamp+hash) changed.
    new_digest = hashlib.md5(result_path.read_bytes()).hexdigest()
    assert new_digest != original_digest
    # No v001.0004 should have been created.
    assert not (
        store_dir / "imap_mag_quality-norm-layer_20260116_v001.0004.json"
    ).exists()
    assert overwrite is True


# ── Disk space threshold checks ───────────────────────────────────────────────


def _disk_usage_at(used_fraction: float) -> shutil.disk_usage.__class__:
    total = 1_000_000_000  # 1 GB
    used = int(total * used_fraction)
    return shutil.disk_usage(Path("/"))._replace(
        total=total, used=used, free=total - used
    )  # type: ignore[attr-defined]


def test_add_file_blocked_when_disk_usage_meets_threshold(temp_folder_path):
    """add_file raises OSError when disk usage equals the configured threshold."""
    manager = _manager(temp_folder_path, disk_usage_threshold=0.95)
    original_file = create_test_file(Path(f"{temp_folder_path}/source.txt"))

    with patch("shutil.disk_usage", return_value=_disk_usage_at(0.95)):
        with pytest.raises(OSError, match=r"95\.0%.*threshold"):
            manager.add_file(
                original_file,
                HKDecodedPathHandler(
                    descriptor="pwr",
                    content_date=datetime(2025, 5, 2),
                    extension="txt",
                ),
            )


def test_add_file_blocked_when_disk_usage_exceeds_threshold(temp_folder_path):
    """add_file raises OSError when disk usage is above the configured threshold."""
    manager = _manager(temp_folder_path, disk_usage_threshold=0.95)
    original_file = create_test_file(Path(f"{temp_folder_path}/source.txt"))

    with patch("shutil.disk_usage", return_value=_disk_usage_at(0.99)):
        with pytest.raises(OSError, match=r"99\.0%.*threshold"):
            manager.add_file(
                original_file,
                HKDecodedPathHandler(
                    descriptor="pwr",
                    content_date=datetime(2025, 5, 2),
                    extension="txt",
                ),
            )


def test_add_file_allowed_when_disk_usage_below_threshold(temp_folder_path):
    """add_file succeeds when disk usage is below the configured threshold."""
    manager = _manager(temp_folder_path, disk_usage_threshold=0.95)
    original_file = create_test_file(Path(f"{temp_folder_path}/source.txt"))

    with patch("shutil.disk_usage", return_value=_disk_usage_at(0.94)):
        (destination, _, _) = manager.add_file(
            original_file,
            HKDecodedPathHandler(
                descriptor="pwr",
                content_date=datetime(2025, 5, 2),
                extension="txt",
            ),
        )

    assert destination.exists()


def test_add_file_uses_parent_when_datastore_not_yet_created(tmp_path):
    """_check_disk_space resolves to an existing ancestor when the datastore dir is absent."""
    nonexistent = tmp_path / "new" / "nested" / "datastore"
    manager = _manager(nonexistent, disk_usage_threshold=0.95)
    original_file = create_test_file(tmp_path / "source.txt")

    with patch("shutil.disk_usage", return_value=_disk_usage_at(0.99)) as mock_usage:
        with pytest.raises(OSError, match="threshold"):
            manager.add_file(
                original_file,
                HKDecodedPathHandler(
                    descriptor="pwr",
                    content_date=datetime(2025, 5, 2),
                    extension="txt",
                ),
            )
        # Should have been called on an existing path (the tmp_path ancestor)
        called_path = mock_usage.call_args[0][0]
        assert called_path.exists()


# ── store_file result ─────────────────────────────────────────────────────────


@pytest.mark.parametrize(
    "existing_content, expected_action",
    [
        (None, DatastoreFileAction.FILE_CREATED),
        ("downloaded content", DatastoreFileAction.UPDATE_SKIPPED_IDENTICAL),
        ("different content", DatastoreFileAction.UPDATE_OVERWRITTEN),
    ],
)
def test_store_file_reports_action_performed(
    temp_folder_path, existing_content, expected_action
):
    # Set up.
    manager = _manager(temp_folder_path)
    original_file = create_test_file(
        temp_folder_path / "work" / "imap_sclk_0032.tsc", "downloaded content"
    )
    destination = temp_folder_path / "spice" / "sclk" / "imap_sclk_0032.tsc"
    if existing_content is not None:
        create_test_file(destination, existing_content)

    handler = SPICEPathHandler.from_filename(original_file)
    assert handler is not None

    # Exercise.
    result = manager.store_file(original_file, handler)

    # Verify.
    assert result.action == expected_action
    assert result.destination == destination
    assert result.path_handler is handler
    assert destination.read_text() == "downloaded content"


def test_add_file_is_deprecated_wrapper_around_store_file(temp_folder_path):
    # Set up.
    manager = _manager(temp_folder_path)
    original_file = create_test_file(
        temp_folder_path / "work" / "imap_sclk_0032.tsc", "downloaded content"
    )
    destination = create_test_file(
        temp_folder_path / "spice" / "sclk" / "imap_sclk_0032.tsc", "different content"
    )
    handler = SPICEPathHandler.from_filename(original_file)
    assert handler is not None

    # Exercise.
    with pytest.deprecated_call():
        (result_path, result_handler, overwritten) = manager.add_file(
            original_file, handler
        )

    # Verify.
    assert result_path == destination
    assert result_handler is handler
    assert overwritten is True


def test_assign_version_sets_next_available_version_without_storing(
    temp_folder_path,
):
    # Set up.
    manager = _manager(temp_folder_path)
    original_file = create_test_file(
        temp_folder_path / "work" / "some_file.txt", "new content"
    )
    existing_file = create_test_file(
        temp_folder_path / "hk/mag/l1/pwr/2025/05/imap_mag_l1_pwr_20250502_v001.txt",
        "old content",
    )
    handler = HKDecodedPathHandler(
        descriptor="pwr", content_date=datetime(2025, 5, 2), extension="txt"
    )

    # Exercise.
    manager.assign_version(original_file, handler)

    # Verify.
    assert handler.version == 2
    assert not existing_file.with_name("imap_mag_l1_pwr_20250502_v002.txt").exists()


def test_assign_version_matches_version_assigned_by_store_file(temp_folder_path):
    # Set up.
    manager = _manager(temp_folder_path)
    original_file = create_test_file(
        temp_folder_path / "work" / "some_file.txt", "new content"
    )
    create_test_file(
        temp_folder_path / "hk/mag/l1/pwr/2025/05/imap_mag_l1_pwr_20250502_v001.txt",
        "old content",
    )
    handler = HKDecodedPathHandler(
        descriptor="pwr", content_date=datetime(2025, 5, 2), extension="txt"
    )
    manager.assign_version(original_file, handler)
    resolved_filename = handler.get_filename()

    # Exercise.
    result = manager.store_file(original_file, handler)

    # Verify.
    assert result.destination.name == resolved_filename


def test_assign_version_reuses_version_of_identical_file(temp_folder_path):
    # Set up.
    manager = _manager(temp_folder_path)
    original_file = create_test_file(
        temp_folder_path / "work" / "some_file.txt", "same content"
    )
    create_test_file(
        temp_folder_path / "hk/mag/l1/pwr/2025/05/imap_mag_l1_pwr_20250502_v001.txt",
        "same content",
    )
    create_test_file(
        temp_folder_path / "hk/mag/l1/pwr/2025/05/imap_mag_l1_pwr_20250502_v002.txt",
        "other content",
    )
    handler = HKDecodedPathHandler(
        descriptor="pwr", content_date=datetime(2025, 5, 2), extension="txt"
    )

    # Exercise.
    manager.assign_version(original_file, handler)

    # Verify.
    assert handler.version == 1


def test_delete_file_removes_file_from_datastore(temp_folder_path):
    # Set up.
    manager = _manager(temp_folder_path)
    existing_file = create_test_file(
        temp_folder_path / "hk/mag/l1/pwr/2025/05/imap_mag_l1_pwr_20250502_v001.txt",
        "content",
    )
    file = File(
        name=existing_file.name,
        path="hk/mag/l1/pwr/2025/05/imap_mag_l1_pwr_20250502_v001.txt",
    )

    # Exercise.
    manager.delete_file(file)

    # Verify.
    assert not existing_file.exists()
    assert file.deletion_date is None


def test_delete_file_does_not_error_when_file_is_missing(temp_folder_path):
    # Set up.
    manager = _manager(temp_folder_path)
    file = File(name="missing.txt", path="hk/mag/l1/pwr/2025/05/missing.txt")

    # Exercise and verify.
    manager.delete_file(file)
