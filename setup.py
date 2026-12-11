import sys
import sysconfig
from os import getenv

from setuptools import Extension, setup

ext_modules = []
if sys.implementation.name == "cpython" and getenv("TSX_BUILD_NATIVE") != "0":
    # Windows Python headers do not define this macro for free-threaded builds.
    define_macros: list[tuple[str, str]] = []
    if sys.platform == "win32" and sysconfig.get_config_var("Py_GIL_DISABLED"):
        define_macros = [("Py_GIL_DISABLED", "1")]
    ext_modules.append(Extension("tsx._iso_native", ["tsx/_iso_native.cpp"], depends=["tsx/_iso_parser.h"], define_macros=define_macros, language="c++"))

setup(ext_modules=ext_modules)
