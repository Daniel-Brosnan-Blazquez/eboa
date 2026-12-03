"""Verify installed resources and initializer defaults without changing databases."""

from contextlib import redirect_stdout
from importlib import import_module
from importlib.resources import files
import io
from pathlib import Path
import shlex
from unittest.mock import patch


def check():
    root = files("eboa")
    for resource in (
        "config/datamodel.json", "config/engine.json", "config/reporting_generators.xml",
        "schemas/reporting_generators_schema.xsd", "cron/boa_cron",
        "datamodel/eboa_data_model.sql", "datamodel/eboa_data_model.dbm",
        "scripts/eboa_init.py", "scripts/eboa_init_ddbb.sh", "schemas/eboa_schema.xsd",
    ):
        assert root.joinpath(resource).is_file(), "Missing installed resource: " + resource

    for component in ("eboa",):
        module = import_module("eboa.scripts." + component + "_init")
        # Intercept the command so this check cannot initialize a database.
        with patch.object(module, "execute_command") as execute, redirect_stdout(io.StringIO()):
            module.init()
        execute.assert_called_once()
        arguments = shlex.split(execute.call_args[0][0])
        model = Path(arguments[arguments.index("-f") + 1])
        expected = root.joinpath("datamodel", component + "_data_model.sql")
        assert model.is_file() and model.samefile(str(expected)), str(model)

    print("Installed package resources and database initializer defaults passed")


if __name__ == "__main__":
    check()
