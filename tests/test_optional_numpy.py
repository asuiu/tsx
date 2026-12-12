import subprocess
import sys
import textwrap
import unittest
from importlib.util import find_spec


class TestOptionalNumPy(unittest.TestCase):
    @unittest.skipUnless(find_spec("numpy") is not None, "requires NumPy")
    def test_importing_tsx_leaves_numpy_unloaded_until_array_conversion(self) -> None:
        self._run_python("""
            import sys
            from tsx import iTSns

            assert "numpy" not in sys.modules
            timestamp = iTSns("1969-12-31T23:59:59.999999999Z")
            assert int(timestamp) == -1
            assert timestamp.isoformat() == "1969-12-31T23:59:59.999999999Z"
            assert "numpy" not in sys.modules

            array = iTSns.to_int64_array([timestamp])
            import numpy as np

            assert array.dtype == np.int64
            assert iTSns.from_int64_array(array) == [timestamp]
            assert int(iTSns(np.int64(-1))) == -1
            assert int(iTSns(np.longlong(-1))) == -1
            """)

    def test_missing_numpy_reports_the_optional_extra_only_for_array_conversion(self) -> None:
        self._run_python("""
            import sys
            sys.modules["numpy"] = None

            from tsx import iTSns

            for convert in (iTSns.from_int64, iTSns.from_int64_array, iTSns.to_int64_array):
                try:
                    convert([])
                except ModuleNotFoundError as error:
                    assert error.name == "numpy"
                    assert "tsx[numpy]" in str(error)
                else:
                    raise AssertionError("array conversion needs NumPy")
            """)

    def _run_python(self, source: str) -> None:
        result = subprocess.run([sys.executable, "-c", textwrap.dedent(source)], capture_output=True, text=True, timeout=30)
        self.assertEqual(result.returncode, 0, result.stderr)
