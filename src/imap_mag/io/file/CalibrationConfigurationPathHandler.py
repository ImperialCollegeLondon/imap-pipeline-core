import logging
import re
from dataclasses import dataclass
from datetime import datetime
from pathlib import Path

from imap_mag.io.file.VersionedPathHandler import VersionedPathHandler
from imap_mag.util.ScienceMode import ScienceMode

logger = logging.getLogger(__name__)

CALIBRATION_CONFIGURATION_DESCRIPTOR_PREFIX = "calibration-configuration"


@dataclass
class CalibrationConfigurationPathHandler(VersionedPathHandler):
    """Handler for calibration configuration files.

    These are the input configuration JSON files used/produced by the calibration
    (e.g. by ``calibrate_l2_offsets``). A file is either a base configuration that
    applies from a start date, or one that covers an explicit date range:

    - ``imap_mag_calibration-configuration-norm_20250925_v001.json`` (base)
    - ``imap_mag_calibration-configuration-norm_20251017_20251017_v001.json`` (range)

    The science mode (``norm`` or ``burst``) is part of the descriptor and must be
    set explicitly. Files are stored in ``YYYY/MM`` subfolders of the root folder,
    by start date. Base and ranged files are versioned independently of each other.
    """

    mode: ScienceMode | None = None
    start_date: datetime | None = None
    end_date: datetime | None = None
    mission: str = "imap"
    instrument: str = "mag"
    extension: str = "json"

    @staticmethod
    def get_root_folder() -> Path:
        """Datastore-relative folder that all calibration configuration files live under."""
        return Path("calibration") / "config" / "input_files"

    @property
    def descriptor(self) -> str:
        super()._check_property_values("descriptor", ["mode"])
        assert self.mode

        return f"{CALIBRATION_CONFIGURATION_DESCRIPTOR_PREFIX}-{self.mode.value}"

    def get_content_date_for_indexing(self) -> datetime | None:
        return self.start_date

    def get_folder_structure(self) -> str:
        super()._check_property_values("folder structure", ["start_date"])
        assert self.start_date

        return (self.get_root_folder() / self.start_date.strftime("%Y/%m")).as_posix()

    def _date_range(self) -> str:
        super()._check_property_values("date range", ["start_date"])
        assert self.start_date

        if self.end_date is None:
            return self.start_date.strftime("%Y%m%d")
        return (
            f"{self.start_date.strftime('%Y%m%d')}_{self.end_date.strftime('%Y%m%d')}"
        )

    def get_filename(self) -> str:
        super()._check_property_values("file name", ["mode", "start_date"])

        return (
            f"{self.mission}_{self.instrument}_{self.descriptor}_{self._date_range()}"
            f"_v{self.version:03d}.{self.extension}"
        )

    def get_unsequenced_pattern(self) -> re.Pattern:
        super()._check_property_values("pattern", ["mode", "start_date"])

        return re.compile(
            rf"{self.mission}_{self.instrument}_{re.escape(self.descriptor)}_"
            rf"{self._date_range()}_v(?P<version>\d+)\.{re.escape(self.extension)}$"
        )

    @classmethod
    def from_filename(
        cls, filename: str | Path
    ) -> "CalibrationConfigurationPathHandler | None":
        mode_by_name = {m.value: m for m in ScienceMode}
        modes = "|".join(re.escape(name) for name in mode_by_name)
        match = re.match(
            rf"imap_mag_{CALIBRATION_CONFIGURATION_DESCRIPTOR_PREFIX}-(?P<mode>{modes})"
            r"_(?P<start_date>\d{8})(?:_(?P<end_date>\d{8}))?_v(?P<version>\d+)\.(?P<ext>json)$",
            Path(filename).name,
        )
        logger.debug(
            f"Filename {filename} matches {match.groupdict(0) if match else 'nothing'} with calibration configuration regex."
        )

        if match is None:
            return None

        return cls(
            mode=mode_by_name[match["mode"]],
            start_date=datetime.strptime(match["start_date"], "%Y%m%d"),
            end_date=datetime.strptime(match["end_date"], "%Y%m%d")
            if match["end_date"]
            else None,
            version=int(match["version"]),
            extension=match["ext"],
        )
