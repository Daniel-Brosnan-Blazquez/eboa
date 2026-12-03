"""
Automated tests for the functions used by reporting submodule

Written by Daniel Brosnan Blázquez

module rboa
"""
# Import python utilities
import os
import unittest
from unittest.mock import patch

# Import auxiliary functions
from rboa.engine.functions import get_rboa_archive_path
# Import exceptions
from rboa.engine.errors import RboaArchivePathNotAvailable


class TestFunctions(unittest.TestCase):
    def test_no_rboa_archive_path(self):
        with patch.dict(os.environ, {}, clear=True):
            with self.assertRaises(RboaArchivePathNotAvailable):
                get_rboa_archive_path()

    def test_configured_rboa_archive_path(self):
        with patch.dict(os.environ, {"RBOA_ARCHIVE_PATH": "/tmp/report-archive"}):
            self.assertEqual(get_rboa_archive_path(), "/tmp/report-archive")
