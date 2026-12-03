"""Regression coverage for reporting resources bundled with EBOA."""
from importlib.resources import files
import os
from pathlib import Path
from tempfile import TemporaryDirectory
import unittest
from unittest.mock import patch

from rboa.resources import config_path, schema_path


class TestResources(unittest.TestCase):
    def test_bundled_configuration_with_empty_legacy_directory(self):
        with TemporaryDirectory() as legacy, patch.dict(os.environ, {"EBOA_RESOURCES_PATH": legacy}, clear=True):
            actual = Path(config_path('reporting_generators.xml'))
            self.assertTrue(actual.is_file())
            self.assertEqual(actual, Path(str(files('eboa').joinpath("config", 'reporting_generators.xml'))))

    def test_existing_legacy_configuration(self):
        with TemporaryDirectory() as legacy, patch.dict(os.environ, {"EBOA_RESOURCES_PATH": legacy}, clear=True):
            expected = Path(legacy) / 'reporting_generators.xml'
            expected.write_text("custom configuration")
            self.assertEqual(Path(config_path('reporting_generators.xml')), expected)

    def test_component_override_precedes_legacy_and_bundled_files(self):
        with TemporaryDirectory() as directory:
            legacy = Path(directory) / "legacy"
            legacy.mkdir()
            (legacy / 'reporting_generators.xml').write_text("legacy configuration")
            override = Path(directory) / "override"
            with patch.dict(os.environ, {"EBOA_RESOURCES_PATH": str(legacy), "RBOA_RESOURCES_PATH": str(override)}, clear=True):
                # An invalid explicit override remains visible instead of silently
                # falling back to an unrelated database configuration.
                self.assertEqual(Path(config_path('reporting_generators.xml')), override / 'reporting_generators.xml')

    def test_bundled_schema_with_empty_legacy_directory(self):
        with TemporaryDirectory() as legacy, patch.dict(os.environ, {"EBOA_SCHEMAS_PATH": legacy}, clear=True):
            actual = Path(schema_path("reporting_generators_schema.xsd"))
            self.assertTrue(actual.is_file())
            self.assertEqual(actual, Path(str(files("eboa").joinpath("schemas", "reporting_generators_schema.xsd"))))

    def test_load_bundled_reporting_configuration(self):
        from rboa.triggering.rboa_triggering import get_reporting_conf

        with TemporaryDirectory() as legacy, patch.dict(os.environ, {
            "EBOA_RESOURCES_PATH": legacy,
            "EBOA_SCHEMAS_PATH": legacy,
        }, clear=True):
            configuration = get_reporting_conf()
            self.assertGreater(len(configuration("/reporting_generators/generator")), 0)

    def test_reject_invalid_reporting_configuration(self):
        from rboa.triggering.rboa_triggering import get_reporting_conf
        from rboa.triggering.errors import ReportingConfigDoesNotPassSchema

        with TemporaryDirectory() as legacy, patch.dict(os.environ, {
            "EBOA_RESOURCES_PATH": legacy,
            "EBOA_SCHEMAS_PATH": legacy,
        }, clear=True):
            (Path(legacy) / "reporting_generators.xml").write_text("<invalid/>")
            with self.assertRaises(ReportingConfigDoesNotPassSchema):
                get_reporting_conf()
