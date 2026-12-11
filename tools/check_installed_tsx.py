"""Verify the installed parser and timestamp constructor."""

import sys
import sysconfig
from importlib import import_module
from importlib.machinery import ExtensionFileLoader
from importlib.util import find_spec
from pathlib import Path


def main() -> None:
    (mode,) = sys.argv[1:]
    assert mode in ("native", "fallback"), mode
    free_threaded = sys.version_info >= (3, 13) and bool(sysconfig.get_config_var("Py_GIL_DISABLED"))
    if sys.version_info >= (3, 13) and free_threaded:
        assert not sys._is_gil_enabled(), "GIL enabled before importing tsx"

    import tsx

    assert tsx.__file__ is not None
    assert Path(tsx.__file__).resolve().is_relative_to(Path(sys.prefix).resolve()), tsx.__file__
    for extension_name in ("tsx._iso_native", "tsx._timestamp_native"):
        native_spec = find_spec(extension_name)
        if mode == "native":
            assert native_spec is not None, f"The installed wheel requires {extension_name}"
            assert isinstance(native_spec.loader, ExtensionFileLoader), native_spec.loader
            import_module(extension_name)
        else:
            assert native_spec is None, f"The fallback wheel includes {extension_name}"

    if mode == "native":
        native_constructor = import_module("tsx._timestamp_native")._TimestampConstructor
        assert tsx.iTSns.__new__ is native_constructor.__new__, "iTSns did not inherit the native constructor"

    if sys.version_info >= (3, 13) and free_threaded:
        assert not sys._is_gil_enabled(), "Importing tsx enabled the GIL"

    text = "1970-01-01T01:00:00.123456789+01:00"
    parsed = tsx.parse_iso_ns(text)
    assert type(parsed) is int and parsed == 123_456_789, parsed
    timestamp = tsx.iTSns(text)
    assert type(timestamp) is tsx.iTSns and int(timestamp) == parsed, timestamp
    assert not hasattr(timestamp, "__dict__"), "The timestamp instance has a dictionary"

    try:
        setattr(timestamp, "label", "meter")
    except AttributeError:
        pass
    else:
        raise AssertionError("The timestamp instance accepted an arbitrary attribute")


if __name__ == "__main__":
    main()
