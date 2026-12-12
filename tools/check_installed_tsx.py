"""Verify the installed native timestamp parser, constructors and formatters."""

import sys
import sysconfig
from importlib import import_module
from importlib.machinery import ExtensionFileLoader
from importlib.util import find_spec
from inspect import isbuiltin, ismethoddescriptor, signature
from pathlib import Path


def main() -> None:
    free_threaded = sys.version_info >= (3, 13) and bool(sysconfig.get_config_var("Py_GIL_DISABLED"))
    if sys.version_info >= (3, 13) and free_threaded:
        assert not sys._is_gil_enabled(), "GIL enabled before importing tsx"

    assert find_spec("numpy") is None, "The base installation pulled in NumPy"
    import tsx

    assert "numpy" not in sys.modules, "Importing tsx loaded optional NumPy"

    assert tsx.__file__ is not None
    assert Path(tsx.__file__).resolve().is_relative_to(Path(sys.prefix).resolve()), tsx.__file__
    for extension_name in ("tsx._iso_native", "tsx._timestamp_native"):
        native_spec = find_spec(extension_name)
        assert native_spec is not None, f"The installed wheel requires {extension_name}"
        assert isinstance(native_spec.loader, ExtensionFileLoader), native_spec.loader
        import_module(extension_name)

    if sys.version_info >= (3, 13) and free_threaded:
        assert not sys._is_gil_enabled(), "Importing tsx enabled the GIL"

    text = "1970-01-01T01:00:00.123456789+01:00"
    parsed = tsx.parse_iso_ns(text)
    assert type(parsed) is int and parsed == 123_456_789, parsed
    timestamp = tsx.iTSns(text)
    assert type(timestamp) is tsx.iTSns and int(timestamp) == parsed, timestamp
    for timestamp_type, expected, expected_basic in (
        (tsx.iTS, "1970-01-01T00:00:00Z", "19700101-000000"),
        (tsx.iTSms, "1970-01-01T00:00:00.123Z", "19700101-000000.123Z"),
        (tsx.iTSus, "1970-01-01T00:00:00.123456Z", "19700101-000000.123456Z"),
        (tsx.iTSns, "1970-01-01T00:00:00.123456789Z", "19700101-000000.123456789Z"),
    ):
        assert isbuiltin(timestamp_type.__new__), f"{timestamp_type.__name__} uses a Python constructor"
        use_zulu = timestamp_type is not tsx.iTS
        for method, expected_signature in (
            (timestamp_type.isoformat, "(self, /, sep='T', timespec='auto')"),
            (timestamp_type.iso, "(self, /, sep='T', timespec='auto')"),
            (timestamp_type.iso_basic, f"(self, /, sep='-', use_zulu={use_zulu})"),
        ):
            assert ismethoddescriptor(method), method
            actual_signature = signature(method)
            assert str(actual_signature) == expected_signature, actual_signature

        value = timestamp_type.from_iso(expected)
        assert type(value) is timestamp_type, value
        assert value.isoformat() == expected, value
        assert value.iso_basic() == expected_basic, value
    assert "numpy" not in sys.modules, "Formatting or parsing loaded optional NumPy"
    assert not hasattr(timestamp, "__dict__"), "The timestamp instance has a dictionary"

    try:
        setattr(timestamp, "label", "meter")
    except AttributeError:
        pass
    else:
        raise AssertionError("The timestamp instance accepted an arbitrary attribute")


if __name__ == "__main__":
    main()
