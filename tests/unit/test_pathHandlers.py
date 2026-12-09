import re
from datetime import datetime
from pathlib import Path

import pytest

from imap_mag.io import (
    FilePathHandlerSelector,
    NoProviderFoundError,
)
from imap_mag.io.file import (
    AncillaryPathHandler,
    CalibrationLayerPathHandler,
    HKBinaryPathHandler,
    HKDecodedPathHandler,
    IALiRTPathHandler,
    L2PrePathHandler,
    SciencePathHandler,
)
from mag_toolkit.calibration import LayerDataFormat


def test_path_handler_returns_correct_values_for_standard_l2_file():
    provider = SciencePathHandler(
        mission="imap",
        instrument="mag",
        level="l2",
        descriptor="norm-mago",
        content_date=datetime(2025, 10, 17),
        version=1,
        extension="cdf",
    )

    assert provider.get_folder_structure() == "science/mag/l2/2025/10"
    assert provider.get_filename() == "imap_mag_l2_norm-mago_20251017_v001.cdf"
    assert provider.supports_sequencing() is True
    assert provider.get_unsequenced_pattern().pattern == (
        r"imap_mag_l2_norm\-mago_20251017_v(?:(?P<major>\d+)\.)?(?P<version>\d+)\.cdf"
    )
    assert provider.get_full_path() == Path(
        "science/mag/l2/2025/10/imap_mag_l2_norm-mago_20251017_v001.cdf"
    )
    assert provider.get_full_path(Path("my_datastore")) == Path(
        "my_datastore/science/mag/l2/2025/10/imap_mag_l2_norm-mago_20251017_v001.cdf"
    )


def test_standard_path_handler_fails_if_given_ancillary_file():
    filename = "imap_mag_l2-norm-offsets_20251017_20251017_v001.cdf"
    provider = SciencePathHandler.from_filename(filename)
    assert provider is None, "SciencePathHandler should not handle ancillary files."


def test_ancillary_file_handler_gives_correct_unsequenced_pattern():
    provider = AncillaryPathHandler(
        mission="imap",
        instrument="mag",
        descriptor="l2-norm-offsets",
        start_date=datetime(2025, 10, 17),
        end_date=datetime(2025, 10, 17),
        version=1,
        extension="cdf",
    )

    assert provider.get_unsequenced_pattern().pattern == (
        r"imap_mag_l2\-norm\-offsets_20251017_20251017_v(?P<version>\d+)\.cdf"
    )


def test_ancillary_file_handler_gives_correct_unsequenced_pattern_without_end_date():
    provider = AncillaryPathHandler(
        mission="imap",
        instrument="mag",
        descriptor="l2-calibration",
        start_date=datetime(2025, 10, 17),
        end_date=None,
        version=1,
        extension="cdf",
    )

    assert provider.get_unsequenced_pattern().pattern == (
        r"imap_mag_l2\-calibration_20251017_v(?P<version>\d+)\.cdf"
    )


def test_get_filename_of_ancillary_path_handler_without_content_date_fails():
    provider = AncillaryPathHandler(
        mission="imap",
        instrument="mag",
        descriptor="l2-norm-offsets",
        end_date=datetime(2025, 10, 17),
        extension="cdf",
    )

    with pytest.raises(
        ValueError,
        match=re.escape("No 'start_date' defined. Cannot generate file name."),
    ):
        provider.get_filename()


def test_get_unsequenced_pattern_of_ancillary_path_handler_without_content_date__fails():
    provider = AncillaryPathHandler(
        mission="imap",
        instrument="mag",
        descriptor="l2-norm-offsets",
        end_date=datetime(2025, 10, 17),
        extension="cdf",
    )

    with pytest.raises(
        ValueError,
        match=re.escape("No 'start_date' defined. Cannot generate pattern."),
    ):
        provider.get_unsequenced_pattern()


def test_ancillary_from_filename_returns_none_if_filename_does_not_match_pattern():
    filename = "imap_mag_l2-notcalibration_20251017_v001.cdf"
    ancillary_provider = AncillaryPathHandler.from_filename(filename)
    assert ancillary_provider is None, (
        "Should return None for invalid ancillary filenames."
    )


def test_calibration_layer_create_new_datafile_handler():
    # Set up.
    path_handler = CalibrationLayerPathHandler(
        version=2,
        descriptor="offsets",
        content_date=datetime(2025, 10, 4),
    )

    # Exercise.
    data_handler = path_handler.create_new_datafile_handler(LayerDataFormat.PARQUET)

    # Verify.
    assert data_handler == CalibrationLayerPathHandler(
        version=2,
        descriptor="offsets",
        extra_descriptor="-data",
        content_date=datetime(2025, 10, 4),
        extension="parquet",
    )


@pytest.mark.parametrize(
    "path, expected_provider, provider_type",
    [
        (
            Path("imap/mag/l1b/2025/10/imap_mag_l1b_norm-mago_20251004_v002.cdf"),
            SciencePathHandler(
                version=2,
                version_major=1,
                has_major_version=False,
                level="l1b",
                descriptor="norm-mago",
                content_date=datetime(2025, 10, 4),
                extension="cdf",
            ),
            "SciencePathHandler",
        ),
        (
            Path(
                "imap/mag/calibration/layer/2025/10/imap_mag_offsets-layer_20251004_v002.json"
            ),
            CalibrationLayerPathHandler(
                version=2,
                descriptor="offsets",
                content_date=datetime(2025, 10, 4),
                _has_major_version=False,
            ),
            "CalibrationLayerPathHandler",
        ),
    ],
)
def test_find_provider_by_path(
    capture_cli_logs, path, expected_provider, provider_type
):
    # Exercise.
    actual_provider = FilePathHandlerSelector.find_by_path(path)

    # Verify.
    assert actual_provider == expected_provider

    assert f"Path handler {provider_type} matches file {path}." in capture_cli_logs.text


@pytest.mark.parametrize(
    "provider, expected_folder_structure",
    (
        (
            HKBinaryPathHandler(
                descriptor="hsk-pw",
                content_date=datetime(2024, 12, 10),
            ),
            "hk/mag/l0/hsk-pw/2024/12",
        ),
        (
            HKDecodedPathHandler(
                descriptor="hsk-pw",
                content_date=datetime(2024, 12, 10),
            ),
            "hk/mag/l1/hsk-pw/2024/12",
        ),
        (
            SciencePathHandler(
                level="l1b",
                descriptor="mago-normal",
                content_date=datetime(2024, 12, 10),
            ),
            "science/mag/l1b/2024/12",
        ),
        (
            SciencePathHandler(
                level="l2",
                content_date=datetime(2024, 12, 10),
            ),
            "science/mag/l2/2024/12",
        ),
    ),
)
def test_get_folder_structure(provider, expected_folder_structure):
    # Exercise.
    actual_folder_structure = provider.get_folder_structure()

    # Verify.
    assert actual_folder_structure == expected_folder_structure


def test_get_folder_structure_error_on_no_date_and_level():
    with pytest.raises(
        ValueError,
        match=re.escape(
            "No 'content_date', 'level' defined. Cannot generate folder structure."
        ),
    ):
        SciencePathHandler().get_folder_structure()


@pytest.mark.parametrize(
    "provider",
    (
        HKBinaryPathHandler(
            content_date=datetime(2024, 12, 10),
            part=3,
            extension="pkts",
        ),
        HKBinaryPathHandler(
            descriptor="hsk-pw",
            part=3,
            extension="pkts",
        ),
        HKBinaryPathHandler(
            descriptor="hsk-pw",
            content_date=datetime(2024, 12, 10),
            part=3,
        ),
        HKDecodedPathHandler(
            content_date=datetime(2024, 12, 10),
            version=3,
            extension="pkts",
        ),
        HKDecodedPathHandler(
            descriptor="hsk-pw",
            version=3,
            extension="pkts",
        ),
        HKDecodedPathHandler(
            descriptor="hsk-pw",
            content_date=datetime(2024, 12, 10),
            version=3,
        ),
    ),
)
def test_get_filename_error_on_no_required_parameter(provider):
    with pytest.raises(
        ValueError,
        match=r"No '[\w,']+' defined. Cannot generate file name.",
    ):
        provider.get_filename()


@pytest.mark.parametrize(
    "filename, expected",
    [
        (
            "imap_mag_l2-norm-offsets_20251017_20251017_v001.cdf",
            AncillaryPathHandler(
                descriptor="l2-norm-offsets",
                start_date=datetime(2025, 10, 17),
                end_date=datetime(2025, 10, 17),
                version=1,
                extension="cdf",
            ),
        ),
        (
            "imap_mag_l2-calibration_20251017_v001.cdf",
            AncillaryPathHandler(
                descriptor="l2-calibration",
                start_date=datetime(2025, 10, 17),
                end_date=None,
                version=1,
                extension="cdf",
            ),
        ),
        (
            "imap_mag_l0_hsk-pw_20241210_003.pkts",
            HKBinaryPathHandler(
                descriptor="hsk-pw",
                content_date=datetime(2024, 12, 10),
                part=3,
                extension="pkts",
            ),
        ),
        (
            "imap_mag_l1_hsk-pw_20251111_v002.pkts",
            HKDecodedPathHandler(
                descriptor="hsk-pw",
                content_date=datetime(2025, 11, 11),
                version=2,
                extension="pkts",
            ),
        ),
        (
            "imap_ialirt_mag_20251014.csv",
            IALiRTPathHandler(
                content_date=datetime(2025, 10, 14),
            ),
        ),
        (
            "imap_mag_l1b_norm-mago_20250502_v001.cdf",
            SciencePathHandler(
                level="l1b",
                descriptor="norm-mago",
                content_date=datetime(2025, 5, 2),
                version=1,
                version_major=1,
                has_major_version=False,
                extension="cdf",
            ),
        ),
        (
            "imap_mag_l2-pre_norm-mago_20251017_v001.cdf",
            L2PrePathHandler(
                level="l2-pre",
                descriptor="norm-mago",
                content_date=datetime(2025, 10, 17),
                version=1,
                version_major=1,
                has_major_version=False,
                extension="cdf",
            ),
        ),
        (
            "imap_mag_l2_norm-mago_20251017_v001.cdf",
            SciencePathHandler(
                level="l2",
                descriptor="norm-mago",
                content_date=datetime(2025, 10, 17),
                version=1,
                version_major=1,
                has_major_version=False,
                extension="cdf",
            ),
        ),
        (
            "imap_mag_l2_norm-dsrf_20261231_v010.cdf",
            SciencePathHandler(
                level="l2",
                descriptor="norm-dsrf",
                content_date=datetime(2026, 12, 31),
                version=10,
                version_major=1,
                has_major_version=False,
                extension="cdf",
            ),
        ),
        (
            "imap_mag_l2_burst_20261231_v010.cdf",
            SciencePathHandler(
                level="l2",
                descriptor="burst",
                content_date=datetime(2026, 12, 31),
                version=10,
                version_major=1,
                has_major_version=False,
                extension="cdf",
            ),
        ),
        (
            "imap_mag_definitely_not_a_standard_spdf_file.txt",
            None,
        ),
    ],
)
def test_find_correct_provider_from_filename(filename, expected):
    actual = FilePathHandlerSelector.find_by_path(filename, throw_if_not_found=False)
    assert actual == expected


@pytest.mark.parametrize(
    "throw_error",
    [True, False],
)
def test_behavior_on_no_suitable_provider_found(capture_cli_logs, throw_error):
    # Setup.
    path = Path("this-is_not_a_supported_file_v002.cdf")

    # Exercise and verify.
    if throw_error:
        with pytest.raises(
            NoProviderFoundError,
            match=re.escape(f"No suitable path handler found for file {path}."),
        ):
            FilePathHandlerSelector.find_by_path(path, throw_if_not_found=True)
    else:
        path_handler = FilePathHandlerSelector.find_by_path(
            path, throw_if_not_found=False
        )
        assert path_handler is None

    assert f"No suitable path handler found for file {path}." in capture_cli_logs.text


# ── Version field parsing and generation ──────────────────────────────────────


@pytest.mark.parametrize(
    "filename, expected_version_major, expected_version, expected_has_major_version",
    [
        (
            "imap_mag_l1a_norm-mago_20250101_v001.0005.cdf",
            1,
            5,
            True,
        ),
        (
            "imap_mag_l2_norm-mago_20250101_v003.cdf",
            1,
            3,
            False,
        ),
    ],
)
def test_science_from_filename_parses_version_fields(
    filename, expected_version_major, expected_version, expected_has_major_version
):
    # Exercise.
    handler = SciencePathHandler.from_filename(filename)

    # Verify.
    assert handler is not None
    assert handler.version_major == expected_version_major
    assert handler.version == expected_version
    assert handler.has_major_version == expected_has_major_version


def test_science_from_filename_with_file_id_adds_default_extension():
    handler = SciencePathHandler.from_filename(
        "imap_mag_l1c_norm-mago_20260501_v002.0003"
    )

    assert handler is not None
    assert handler.level == "l1c"
    assert handler.descriptor == "norm-mago"
    assert handler.content_date == datetime(2026, 5, 1)
    assert handler.version == 3
    assert handler.version_major == 2
    assert handler.has_major_version is True
    assert handler.get_filename() == "imap_mag_l1c_norm-mago_20260501_v002.0003.cdf"
    assert handler.get_full_path() == Path(
        "science/mag/l1c/2026/05/imap_mag_l1c_norm-mago_20260501_v002.0003.cdf"
    )


def test_science_from_filename_with_file_name_():
    handler = SciencePathHandler.from_filename(
        "imap_mag_l1c_norm-mago_20260501_v004.0003.cdf"
    )

    assert handler is not None
    assert handler.level == "l1c"
    assert handler.descriptor == "norm-mago"
    assert handler.content_date == datetime(2026, 5, 1)
    assert handler.version == 3
    assert handler.version_major == 4
    assert handler.has_major_version is True
    assert handler.extension == "cdf"
    assert handler.get_filename() == "imap_mag_l1c_norm-mago_20260501_v004.0003.cdf"
    assert handler.get_full_path() == Path(
        "science/mag/l1c/2026/05/imap_mag_l1c_norm-mago_20260501_v004.0003.cdf"
    )


def test_science_get_filename_with_major_version_produces_new_format():
    # Set up.
    handler = SciencePathHandler(
        level="l1a",
        descriptor="norm-mago",
        content_date=datetime(2025, 1, 1),
        version=5,
        version_major=1,
        has_major_version=True,
        extension="cdf",
    )

    # Exercise and verify.
    assert handler.get_filename() == "imap_mag_l1a_norm-mago_20250101_v001.0005.cdf"


def test_science_get_filename_without_major_version_produces_legacy_format():
    # Set up.
    handler = SciencePathHandler(
        level="l2-pre",
        descriptor="norm-mago",
        content_date=datetime(2025, 1, 1),
        version=3,
        version_major=1,
        has_major_version=False,
        extension="cdf",
    )

    # Exercise and verify.
    assert handler.get_filename() == "imap_mag_l2-pre_norm-mago_20250101_v003.cdf"


def test_science_get_unsequenced_pattern_matches_both_formats():
    # Set up.
    handler = SciencePathHandler(
        level="l1a",
        descriptor="norm-mago",
        content_date=datetime(2025, 1, 1),
        extension="cdf",
    )

    # Exercise.
    pattern = handler.get_unsequenced_pattern()

    # Verify.
    assert pattern.match("imap_mag_l1a_norm-mago_20250101_v001.0005.cdf") is not None
    assert pattern.match("imap_mag_l1a_norm-mago_20250101_v003.cdf") is not None


# ── CalibrationLayerPathHandler version round-trips ───────────────────────────


@pytest.mark.parametrize(
    "filename, expected_version_major, expected_version, expected_has_major_version",
    [
        (
            "imap_mag_noop-layer_20250101_v001.0005.json",
            1,
            5,
            True,
        ),
        (
            "imap_mag_noop-layer_20250101_v003.json",
            0,
            3,
            False,
        ),
    ],
)
def test_calibration_layer_from_filename_parses_version_fields(
    filename, expected_version_major, expected_version, expected_has_major_version
):
    # Exercise.
    handler = CalibrationLayerPathHandler.from_filename(filename)

    # Verify.
    assert handler is not None
    assert handler.version_major == expected_version_major
    assert handler.version == expected_version
    assert handler._has_major_version == expected_has_major_version


def test_calibration_layer_get_filename_with_major_version_produces_new_format():
    # Set up.
    handler = CalibrationLayerPathHandler(
        descriptor="noop",
        content_date=datetime(2025, 1, 1),
        version=5,
        version_major=1,
        _has_major_version=True,
    )

    # Exercise and verify.
    assert handler.get_filename() == "imap_mag_noop-layer_20250101_v001.0005.json"


def test_calibration_layer_get_filename_without_major_version_produces_legacy_format():
    # Set up.
    handler = CalibrationLayerPathHandler(
        descriptor="noop",
        content_date=datetime(2025, 1, 1),
        version=3,
        version_major=1,
        _has_major_version=False,
    )

    # Exercise and verify.
    assert handler.get_filename() == "imap_mag_noop-layer_20250101_v003.json"


@pytest.mark.parametrize(
    "versioning_mode, allow_overwrite, expected",
    [
        (SciencePathHandler.VersionMode.MAX_VERSION_PLUS_ONE, False, False),
        (SciencePathHandler.VersionMode.MAX_VERSION_PLUS_ONE, True, True),
        (SciencePathHandler.VersionMode.USER_OVERRIDE, False, True),
        (SciencePathHandler.VersionMode.USER_OVERRIDE, True, True),
    ],
)
def test_versioned_handler_should_replace_existing_version(
    versioning_mode, allow_overwrite, expected
):
    handler = SciencePathHandler(
        level="l2-pre",
        descriptor="norm-srf",
        content_date=datetime(2026, 1, 16),
        version=5,
        extension="cdf",
        versioning_mode=versioning_mode,
        allow_overwrite=allow_overwrite,
    )

    assert handler.should_replace_existing_version() is expected


def test_unsequenced_handler_never_replaces_existing_version():
    handler = IALiRTPathHandler(content_date=datetime(2025, 10, 14))

    assert handler.should_replace_existing_version() is False
