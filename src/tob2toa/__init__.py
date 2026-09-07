from importlib.metadata import PackageNotFoundError
from importlib.metadata import version as _version

from .tob2toa import (
    combine_tob3_files,
    convert_tob3_to_toa5,
    parse_header,
    tob3_to_dataframe,
)

try:
    # Single source of truth is the "version" field in pyproject.toml.
    __version__ = _version("tob2toa")
except PackageNotFoundError:  # running from a source tree that was never installed
    __version__ = "0.0.0.dev0"

__all__ = ["combine_tob3_files", "convert_tob3_to_toa5", "parse_header", "tob3_to_dataframe"]
