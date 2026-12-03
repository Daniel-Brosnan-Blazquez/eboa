"""Locate component assets while supporting existing shared BOA directories."""

from importlib.resources import files
import os
from pathlib import Path


def resource_path(component, directory, filename, package=None):
    """Prefer component overrides, existing legacy files, then bundled assets."""
    suffix = "SCHEMAS_PATH" if directory == "schemas" else "RESOURCES_PATH"
    override = os.environ.get(component.upper() + "_" + suffix)
    if override is not None:
        return str(Path(override) / filename)
    legacy = os.environ.get("EBOA_" + suffix)
    if legacy is not None:
        candidate = Path(legacy) / filename
        if candidate.is_file():
            return str(candidate)
    return str(files(package or component).joinpath(directory, filename))
