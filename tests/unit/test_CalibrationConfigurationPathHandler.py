"""Tests for CalibrationConfigurationPathHandler."""

from datetime import datetime
from pathlib import Path

import pytest

from imap_mag.io.file import (
    AncillaryPathHandler,
    CalibrationConfigurationPathHandler,
)
from imap_mag.io.FilePathHandlerSelector import FilePathHandlerSelector
from imap_mag.util import ScienceMode

START = datetime(2026, 10, 1)
END = datetime(2026, 10, 2)


def _handler(
    end_date: datetime | None = END,
    version: int = 3,
    mode: ScienceMode = ScienceMode.Normal,
) -> CalibrationConfigurationPathHandler:
    return CalibrationConfigurationPathHandler(
        mode=mode, start_date=START, end_date=end_date, version=version
    )


class TestCalibrationConfigurationPathHandler:
    def test_full_path_with_date_range(self):
        assert _handler().get_full_path(Path("/store")) == Path(
            "/store/calibration/config/input_files/2026/10/"
            "imap_mag_calibration-configuration-norm_20261001_20261002_v003.json"
        )

    def test_filename_base_configuration_has_only_start_date(self):
        assert (
            _handler(end_date=None).get_filename()
            == "imap_mag_calibration-configuration-norm_20261001_v003.json"
        )

    def test_folder_uses_start_date_year_and_month(self):
        handler = CalibrationConfigurationPathHandler(
            mode=ScienceMode.Normal,
            start_date=datetime(2026, 9, 30),
            end_date=datetime(2026, 10, 1),
        )
        assert (
            handler.get_folder_structure() == "calibration/config/input_files/2026/09"
        )

    def test_content_date_is_start_date(self):
        assert _handler().get_content_date_for_indexing() == START

    @pytest.mark.parametrize("end_date", [None, END])
    def test_from_filename_round_trips(self, end_date):
        handler = _handler(end_date=end_date)
        parsed = CalibrationConfigurationPathHandler.from_filename(
            handler.get_filename()
        )
        assert parsed == handler

    def test_filename_burst_mode(self):
        assert (
            _handler(mode=ScienceMode.Burst).get_filename()
            == "imap_mag_calibration-configuration-burst_20261001_20261002_v003.json"
        )

    def test_from_filename_parses_burst_mode(self):
        parsed = CalibrationConfigurationPathHandler.from_filename(
            "imap_mag_calibration-configuration-burst_20261001_v002.json"
        )
        assert parsed is not None
        assert parsed.mode == ScienceMode.Burst
        assert parsed.version == 2

    def test_unsequenced_pattern_is_mode_specific(self):
        pattern = _handler(mode=ScienceMode.Normal).get_unsequenced_pattern()

        assert not pattern.search(_handler(mode=ScienceMode.Burst).get_filename())

    @pytest.mark.parametrize(
        "filename",
        [
            "imap_mag_l2-calibration_20261001_v001.cdf",
            "imap_mag_mago-spin-plane-offsets_20261001_v001.csv",
            "imap_mag_calibration-configuration-norm_20261001_v001.csv",
            "imap_mag_calibration-configuration-norm_20261001_v001.json.bak",
            "imap_mag_calibration-configuration_20261001_v001.json",
            "imap_mag_calibration-configuration-other_20261001_v001.json",
            "something_else.json",
        ],
    )
    def test_from_filename_rejects_other_files(self, filename):
        assert CalibrationConfigurationPathHandler.from_filename(filename) is None

    def test_unsequenced_pattern_matches_all_versions_of_same_range_only(self):
        pattern = _handler().get_unsequenced_pattern()

        assert pattern.fullmatch(_handler(version=1).get_filename())
        assert pattern.fullmatch(_handler(version=42).get_filename())
        assert not pattern.fullmatch(_handler(end_date=None).get_filename())

    def test_unsequenced_pattern_rejects_trailing_suffix(self):
        pattern = _handler().get_unsequenced_pattern()

        assert pattern.search(_handler(version=3).get_filename())
        assert not pattern.search(_handler(version=3).get_filename() + ".bak")

    def test_requires_start_date(self):
        with pytest.raises(ValueError, match="start_date"):
            CalibrationConfigurationPathHandler(mode=ScienceMode.Normal).get_filename()

    def test_requires_mode(self):
        with pytest.raises(ValueError, match="mode"):
            CalibrationConfigurationPathHandler(start_date=START).get_filename()


@pytest.mark.parametrize("end_date", [None, END])
def test_selector_finds_configuration_handler(end_date):
    handler = _handler(end_date=end_date)
    found = FilePathHandlerSelector.find_by_path(Path(handler.get_filename()))
    assert found == handler


def test_selector_still_finds_ancillary_calibration_files():
    found = FilePathHandlerSelector.find_by_path(
        Path("imap_mag_l2-calibration_20261001_v001.cdf")
    )
    assert isinstance(found, AncillaryPathHandler)
