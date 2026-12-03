"""Check model selection without executing database initialization commands."""

from contextlib import redirect_stdout
import io
import shlex
import unittest
from unittest.mock import call, patch

from eboa.scripts import eboa_init


class TestDatamodelSelection(unittest.TestCase):
    def test_explicit_path_takes_precedence(self):
        with patch.object(eboa_init.os.path, "isfile", return_value=True) as isfile:
            self.assertEqual(eboa_init.resolve_datamodel_path("/custom/model.sql"), "/custom/model.sql")
        isfile.assert_called_once_with("/custom/model.sql")

    def test_missing_explicit_path_does_not_initialize_another_model(self):
        with patch.object(eboa_init.os.path, "isfile", return_value=False) as isfile, patch.object(eboa_init, "execute_command") as execute, redirect_stdout(io.StringIO()):
            with self.assertRaises(SystemExit) as error:
                eboa_init.init("/missing/model.sql")
        self.assertEqual(error.exception.code, -1)
        isfile.assert_called_once_with("/missing/model.sql")
        execute.assert_not_called()

    def test_packaged_model_takes_precedence_over_docker_default(self):
        with patch.object(eboa_init.os.path, "isfile", return_value=True) as isfile:
            self.assertEqual(eboa_init.resolve_datamodel_path(), eboa_init.PACKAGE_DATAMODEL_PATH)
        isfile.assert_called_once_with(eboa_init.PACKAGE_DATAMODEL_PATH)

    def test_missing_packaged_model_uses_docker_default(self):
        with patch.object(eboa_init.os.path, "isfile", side_effect=[False, True]) as isfile:
            self.assertEqual(eboa_init.resolve_datamodel_path(), eboa_init.DEFAULT_DATAMODEL_PATH)
        self.assertEqual(isfile.call_args_list, [
            call(eboa_init.PACKAGE_DATAMODEL_PATH),
            call(eboa_init.DEFAULT_DATAMODEL_PATH),
        ])

    def test_missing_models_do_not_start_initialization(self):
        output = io.StringIO()
        with patch.object(eboa_init.os.path, "isfile", return_value=False), patch.object(eboa_init, "execute_command") as execute, redirect_stdout(output):
            with self.assertRaises(SystemExit) as error:
                eboa_init.init()
        self.assertEqual(error.exception.code, -1)
        self.assertIn(eboa_init.PACKAGE_DATAMODEL_PATH, output.getvalue())
        self.assertIn(eboa_init.DEFAULT_DATAMODEL_PATH, output.getvalue())
        execute.assert_not_called()

    def test_initializer_passes_docker_fallback_to_database_script(self):
        with patch.object(eboa_init.os.path, "isfile", side_effect=[False, True]), patch.object(eboa_init, "execute_command") as execute, redirect_stdout(io.StringIO()):
            eboa_init.init()
        execute.assert_called_once()
        arguments = shlex.split(execute.call_args.args[0])
        self.assertEqual(arguments[0], "eboa_init_ddbb.sh")
        self.assertEqual(arguments[arguments.index("-f") + 1], "/datamodel/eboa_data_model.sql")
