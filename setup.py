import sys
import sysconfig

from setuptools import Extension, setup

implementation = sys.implementation.name
if implementation not in {"cpython", "pypy", "graalpy"}:
    raise RuntimeError("tsx requires CPython, PyPy or GraalPy. Install 'tsx<0.4.0' for a Python-only version.")

# Windows Python headers do not define this macro for free-threaded builds.
define_macros: list[tuple[str, str]] = []
if implementation != "cpython":
    define_macros.append(("TSX_PORTABLE_PYTHON", "1"))
elif sys.platform == "win32" and sysconfig.get_config_var("Py_GIL_DISABLED"):
    define_macros.append(("Py_GIL_DISABLED", "1"))
headers = ["tsx/_iso_parser.h", "tsx/_iso_python.h", "tsx/_iso_format.h"]
ext_modules = [
    Extension("tsx._date_native", ["tsx/_date_native.cpp"], depends=headers, define_macros=define_macros, language="c++"),
    Extension("tsx._iso_native", ["tsx/_iso_native.cpp"], depends=headers, define_macros=define_macros, language="c++"),
    Extension("tsx._timestamp_native", ["tsx/_timestamp_native.cpp"], depends=headers, define_macros=define_macros, language="c++"),
]

setup(ext_modules=ext_modules, package_data={"tsx": ["_date_native.pyi", "_iso_native.pyi", "_timestamp_native.pyi", "py.typed"]})
