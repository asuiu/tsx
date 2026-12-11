"""Verify that the installed package supplies the expected parser."""

import sys
import sysconfig
from importlib import import_module
from importlib.machinery import ExtensionFileLoader
from importlib.util import find_spec
from pathlib import Path

from aicodesign import ai_draft


@ai_draft("gpt-6.2-sol", show_warning=False)
def main() -> None:
    (mode,) = sys.argv[1:]
    assert mode in ("native", "fallback"), mode
    free_threaded = sys.version_info >= (3, 13) and bool(sysconfig.get_config_var("Py_GIL_DISABLED"))
    if sys.version_info >= (3, 13) and free_threaded:
        assert not sys._is_gil_enabled(), "GIL enabled before importing tsx"

    import tsx

    assert tsx.__file__ is not None
    assert Path(tsx.__file__).resolve().is_relative_to(Path(sys.prefix).resolve()), tsx.__file__
    native_spec = find_spec("tsx._iso_native")
    if mode == "native":
        assert native_spec is not None, "The installed wheel requires tsx._iso_native"
        assert isinstance(native_spec.loader, ExtensionFileLoader), native_spec.loader
        import_module(native_spec.name)
    else:
        assert native_spec is None, "Fallback tests require a wheel without the native extension"

    if sys.version_info >= (3, 13) and free_threaded:
        assert not sys._is_gil_enabled(), "Importing tsx enabled the GIL"

    parsed = tsx.parse_iso_ns("1970-01-01T01:00:00.123456789+01:00")
    assert type(parsed) is int and parsed == 123_456_789, parsed


if __name__ == "__main__":
    main()
