"""Check release artifacts without importing EBOA or connecting to a database."""

from email.parser import BytesParser
from pathlib import Path
import sys
import tarfile
import zipfile


def check(directory):
    wheels = list(directory.glob("*.whl"))
    sdists = list(directory.glob("*.tar.gz"))
    assert len(wheels) == len(sdists) == 1, "Expected one wheel and one sdist"

    with zipfile.ZipFile(wheels[0]) as wheel:
        names = wheel.namelist()
        metadata_name, = [name for name in names if name.endswith(".dist-info/METADATA")]
        metadata = BytesParser().parsebytes(wheel.read(metadata_name))
        assert metadata["Name"] == "eboa"
        assert metadata["License-Expression"] == "MIT"
        assert metadata["Description-Content-Type"] == "text/markdown"
        assert not any(requirement.lower().startswith("rboa") for requirement in metadata.get_all("Requires-Dist", [])), "RBOA must be bundled, not a dependency"
        for package in ("eboa", "rboa"):
            assert package + "/__init__.py" in names, "Missing package: " + package
        package_roots = {
            name.split("/", 1)[0] for name in names
            if "/" in name and not name.split("/", 1)[0].endswith((".dist-info", ".data"))
        }
        assert package_roots == {"eboa", "rboa"}, "Unexpected packages in wheel: " + repr(package_roots)
        for asset in (
            "config/datamodel.json", "config/engine.json", "config/reporting_generators.xml",
            "schemas/reporting_generators_schema.xsd", "schemas/eboa_schema.xsd",
            "schemas/eboa_schema.json", "datamodel/eboa_data_model.sql",
            "cron/boa_cron", "scripts/eboa_init.py", "scripts/eboa_init_ddbb.sh",
        ):
            assert "eboa/" + asset in names, "Missing package resource: " + asset
        for command in (
            "eboa_init.py", "eboa_init_ddbb.sh",
            "eboa_ingestion.py", "eboa_triggering.py", "rboa_reporting.py", "rboa_triggering.py",
        ):
            assert any(name.endswith("/scripts/" + command) for name in names), command
        for license_file in ("LICENSE", "AUTHORS"):
            assert any(name.endswith("/licenses/" + license_file) for name in names)

    with tarfile.open(sdists[0]) as sdist:
        source_names = [member.name.split("/", 1)[-1] for member in sdist.getmembers() if member.isfile()]
        for name in ("pyproject.toml", "README.md", "LICENSE", "AUTHORS",
                     "src/eboa/config/datamodel.json", "src/eboa/schemas/eboa_schema.xsd",
                     "src/eboa/datamodel/eboa_data_model.sql", "src/rboa/engine/engine.py",
                     "src/rboa/resources.py", "src/eboa/config/reporting_generators.xml",
                     "src/eboa/schemas/reporting_generators_schema.xsd"):
            assert name in source_names, "Missing source file: " + name

    resource_directories = tuple("src/eboa/" + name + "/" for name in
                                 ("config", "cron", "datamodel", "schemas", "scripts"))
    for name in source_names:
        if name.startswith(resource_directories):
            assert name[4:] in names, "Source resource missing from wheel: " + name
    assert not any(".data/data/share/eboa/" in name for name in names), "Assets must live inside the package"

    for name in names + source_names:
        assert not set(Path(name).parts).intersection({"tests", "examples", "__pycache__"}), name
        assert not name.endswith((".pyc", ".swp")), name
    print("Validated wheel and sdist contents for EBOA " + metadata["Version"])


if __name__ == "__main__":
    check(Path(sys.argv[1] if len(sys.argv) > 1 else "dist"))
