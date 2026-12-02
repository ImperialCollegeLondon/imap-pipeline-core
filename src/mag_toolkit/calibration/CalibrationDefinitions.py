from abc import ABC
from enum import Enum, StrEnum
from pathlib import Path
from typing import Annotated

import numpy as np
from pydantic import (
    BaseModel,
    BeforeValidator,
    ConfigDict,
    Field,
    PlainSerializer,
)


class CONSTANTS:
    L2_SKELETON_CDF = "resource/l2_dsrf_skeleton.cdf"
    OFFSET_SKELETON_CDF = "resource/imap_mag_l2-norm-offsets_20250421_20250421_v001.cdf"
    CDF_FLOAT_FILLVAL = -1e31  # ISTP compliant FILLVAL for CDF_FLOAT

    class CDF_VARS:
        EPOCH = "epoch"
        VECTORS = "vectors"
        MAGNITUDE = "magnitude"
        RANGE = "range"
        OFFSETS = "offsets"
        TIMEDELTAS = "timedeltas"
        QUALITY_FLAG = "quality_flag"
        QUALITY_FLAGS = "quality_flags"
        QUALITY_BITMASK = "quality_bitmask"
        VALIDITY_START_DATETIME = "validity_start_datetime"
        VALIDITY_END_DATETIME = "validity_end_datetime"

    class CDF_COORDS:
        AXIS = "axis"
        X = "x"
        Y = "y"
        Z = "z"
        DIRECTION = "direction"

    class CDF_ATTRS:
        GENERATION_DATE = "Generation_date"
        DATA_VERSION = "Data_version"
        LOGICAL_FILE_ID = "Logical_file_id"
        LOGICAL_SOURCE = "Logical_source"
        MISSION_GROUP = "Mission_group"
        IS_MAGO = "is_mago"
        PARENTS = "Parents"
        START_DATE = "Start_date"
        CALIBRATION_DEPENDENCIES = "Calibration_Dependencies"
        GROUND_SOFTWARE_VERSION_MAG = "ground_software_version_mag"

    class CSV_VARS:
        EPOCH = "time"
        RAW_EPOCH = "epoch"
        X = "x"
        Y = "y"
        Z = "z"
        OFFSET_X = "offset_x"
        OFFSET_Y = "offset_y"
        OFFSET_Z = "offset_z"
        MAGNITUDE = "magnitude"
        RANGE = "range"
        TIMEDELTA = "timedelta"
        QUALITY_FLAG = "quality_flag"
        QUALITY_BITMASK = "quality_bitmask"


class ArbitraryTypesAllowedBaseModel(BaseModel):
    model_config = ConfigDict(arbitrary_types_allowed=True)


class CalibrationMethod(Enum):
    def __init__(self, short_name: str, long_name: str) -> None:
        super().__init__()

        # Typer does not support Enums with tuple values,
        # so we need to overwrite the value with a string name
        self._value_ = short_name

        self.short_name = short_name
        self.long_name = long_name

    # NOOP is not a selectable calibration job; it is retained only as the internal
    # descriptor/method for the zero-offset layer that ``apply`` auto-creates when no
    # calibration layers are supplied.
    NOOP = "noop", "noop"
    SUM = "sum", "Sum of other calibrations"
    SET_QUALITY_AND_NAN = "quality", "Set Quality and NaN"
    SCRIPTED_L2_CALIBRATION = (
        "manual",
        "Scripted L2 Calibration (MATLAB calibrate L2 script)",
    )
    SCRIPTED_LEINWEBER_CALIBRATION = (
        "leinweber",
        "Automatic Leinweber Calibration (MATLAB Leinweber generate offsets script)",
    )

    @classmethod
    def from_string(cls, name: str) -> "CalibrationMethod":
        for method in cls:
            if method.short_name == name or method.long_name == name:
                return method

        raise ValueError(f"Unknown calibration method: {name}")


class ConfigureMidpoint(StrEnum):
    """How generate_raw_leinweber_offset derives its analysis midpoint from the date.

    Mirrors the ``Options.configure_midpoint`` name-value option of the MATLAB
    tool exactly (values are passed straight through).
    """

    USE_DATE_AS_IS = "USE_DATE_AS_IS"
    USE_MID_DAY = "USE_MID_DAY"
    USE_12_HRS_AFTER_PIVOT_PLATFORM_MOVEMENT = (
        "USE_12_HRS_AFTER_PIVOT_PLATFORM_MOVEMENT"
    )


class LayerDataFormat(StrEnum):
    """File format for the companion data file of a calibration layer.

    PARQUET: Apache Parquet, zstd-compressed (default; compact, cross-language).
    CSV: comma-separated values (human-readable).
    """

    PARQUET = "parquet"
    CSV = "csv"


class FileType(StrEnum):
    """File format of a calibration layer's actual data — either a companion
    csv/parquet file (see ``LayerDataFormat``) or a self-contained CDF/JSON layer.
    """

    CSV = "csv"
    CDF = "cdf"
    JSON = "json"
    PARQUET = "parquet"


class ConversionStrategy(StrEnum):
    """How the calibrate-convert flow handles the versioning of converted layers.

    OVERWRITE: replace the original layer files (JSON + companion data file) in
        place, keeping the same version.
    CREATE_NEW_VERSION: leave the original layer files untouched and publish the
        converted layer as a new version.
    """

    OVERWRITE = "overwrite"
    CREATE_NEW_VERSION = "create_new_version"


class DatastoreAccessMode(StrEnum):
    """How a calibration job that shells out to MATLAB accesses the datastore.

    READ_DIRECTLY: MATLAB reads the datastore in place via the path in the
        generated file-path config (default).
    LOCAL_WORK_FOLDER_COPY: a sparse copy of just the files needed for the days
        being calibrated is built in the work folder, and MATLAB is pointed at
        that instead.
    """

    READ_DIRECTLY = "read_directly"
    LOCAL_WORK_FOLDER_COPY = "local_work_folder_copy"


class CreateOffsets(StrEnum):
    """Whether the MATLAB calibration script should produce offset files.

    AUTOMATIC: produce offsets for normal mode, skip for burst mode (default).
    YES: always produce offsets regardless of mode.
    NO: never produce offsets regardless of mode.
    """

    AUTOMATIC = "automatic"
    ALWAYS = "yes"
    NEVER = "no"


class Sensor(StrEnum):
    MAGO = "MAGo"
    MAGI = "MAGi"


class ValueType(StrEnum):
    VECTOR = "vector"
    BOUNDARY_CHANGES_ONLY = "boundary_changes"


class Mission(StrEnum):
    IMAP = "IMAP"


def convert_time(value: str) -> np.datetime64:
    return np.datetime64(value, "ns")


def serialize_dt(dt: np.datetime64, _info):
    return np.datetime_as_string(dt)


class CalibrationMetadata(ArbitraryTypesAllowedBaseModel):
    data_filename: Path | None = None
    data_hash: str | None = None
    dependencies: list[str] = []
    # Dependencies of the layers summed into an offsets file, written to the
    # offsets CDF as the Calibration_Dependencies global attribute.
    calibration_dependencies: set[str] = Field(default_factory=set, exclude=True)
    science: list[str]
    content_date: Annotated[
        np.datetime64 | None,
        BeforeValidator(convert_time),
        PlainSerializer(serialize_dt, return_type=str),
    ] = None
    creation_timestamp: Annotated[
        np.datetime64,
        BeforeValidator(convert_time),
        PlainSerializer(serialize_dt, return_type=str),
    ]
    comment: str | None = None
    ground_software_version: str | None = None


class Value(ArbitraryTypesAllowedBaseModel, ABC):
    time: Annotated[
        np.datetime64,
        BeforeValidator(convert_time),
        PlainSerializer(serialize_dt, return_type=str),
    ]
    value: list[float]
    magnitude: float | None = None


class CalibrationValue(Value):
    timedelta: float = 0.0
    quality_flag: int = 0
    quality_bitmask: int = 0


class ScienceValue(Value):
    range: int
    quality_flag: int | None = 0
    quality_bitmask: int | None = 0


class Validity(ArbitraryTypesAllowedBaseModel):
    start: Annotated[
        np.datetime64,
        BeforeValidator(convert_time),
        PlainSerializer(serialize_dt, return_type=str),
    ]
    end: Annotated[
        np.datetime64,
        BeforeValidator(convert_time),
        PlainSerializer(serialize_dt, return_type=str),
    ]
