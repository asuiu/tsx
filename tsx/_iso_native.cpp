#define PY_SSIZE_T_CLEAN
#include <Python.h>

#include "_iso_format.h"
#include "_iso_python.h"

namespace {

using tsx::IsoInstant;

PyObject* parse_rounded_units(PyObject*, PyObject* const* args, Py_ssize_t nargs) {
    if (nargs != 3) {
        PyErr_SetString(PyExc_TypeError, "expected timestamp text, utc and precision digits");
        return nullptr;
    }
    IsoInstant instant;
    const int status = tsx::parse_python_text(args[0], args[1], instant);
    if (status < 0) {
        return nullptr;
    }
    if (status == 0 || !PyLong_CheckExact(args[2])) {
        Py_RETURN_NONE;
    }
    int overflow;
    const long digits = PyLong_AsLongAndOverflow(args[2], &overflow);
    if (overflow || (digits != 0 && digits != 3 && digits != 6)) {
        Py_RETURN_NONE;
    }
    const auto value = digits == 0 ? tsx::round_datetime_units<0>(instant)
        : digits == 3 ? tsx::round_datetime_units<3>(instant) : tsx::round_datetime_units<6>(instant);
    return PyLong_FromLongLong(value);
}

PyObject* call_fallback(const char* name, PyObject* const* args, Py_ssize_t positional_count, PyObject* keywords) {
    PyObject* module = PyImport_ImportModule("tsx._iso");
    if (module == nullptr) {
        return nullptr;
    }
    PyObject* fallback = PyObject_GetAttrString(module, name);
    Py_DECREF(module);
    if (fallback == nullptr) {
        return nullptr;
    }
    PyObject* result = PyObject_Vectorcall(fallback, args, positional_count, keywords);
    Py_DECREF(fallback);
    return result;
}

template <std::int64_t units_per_second>
PyObject* parse_scalar(PyObject*, PyObject* const* args, Py_ssize_t positional_count, PyObject* keywords) {
    PyObject* text = positional_count == 1 ? args[0] : nullptr;
    PyObject* utc = Py_True;
    if (keywords != nullptr) {
        const auto count = PyTuple_GET_SIZE(keywords);
        for (Py_ssize_t i = 0; i < count; ++i) {
            PyObject* key = PyTuple_GET_ITEM(keywords, i);
            if (PyUnicode_CompareWithASCIIString(key, "utc") == 0) {
                utc = args[positional_count + i];
            } else if (text == nullptr && PyUnicode_CompareWithASCIIString(key, "text") == 0) {
                text = args[positional_count + i];
            } else {
                text = nullptr;
                break;
            }
        }
    }
    if (text != nullptr && positional_count <= 1) {
        if (units_per_second == tsx::nanos_per_second) {
            tsx::IsoInstant instant;
            const int status = tsx::parse_python_text(text, utc, instant, true);
            if (status != 0) {
                return status > 0 ? tsx::instant_nanoseconds(instant) : nullptr;
            }
        } else {
            std::int64_t value;
            const int status = tsx::parse_python_text<units_per_second>(text, utc, value);
            if (status != 0) {
                return status > 0 ? PyLong_FromLongLong(value) : nullptr;
            }
        }
    }

    const char* name = units_per_second == tsx::nanos_per_second ? "parse_iso_ns"
        : units_per_second == 1000000 ? "parse_iso_us" : units_per_second == 1000 ? "parse_iso_ms" : "parse_iso_s";
    return call_fallback(name, args, positional_count, keywords);
}

PyObject* parse_strict(PyObject*, PyObject* const* args, Py_ssize_t positional_count, PyObject* keywords) {
    const bool by_position = positional_count == 1 && keywords == nullptr;
    const bool by_keyword = positional_count == 0 && keywords != nullptr && PyTuple_GET_SIZE(keywords) == 1
        && PyUnicode_CompareWithASCIIString(PyTuple_GET_ITEM(keywords, 0), "text") == 0;
    if (by_position || by_keyword) {
        tsx::IsoInstant instant;
        const int status = tsx::parse_python_instant(args[0], instant, true);
        if (status < 0) {
            return nullptr;
        }
        if (status > 0) {
            if (!instant.has_offset) {
                PyErr_SetString(PyExc_ValueError, "ISO timestamp requires an explicit UTC offset");
                return nullptr;
            }
            return tsx::instant_nanoseconds(instant);
        }
    }
    return call_fallback("parse_iso_ns_strict", args, positional_count, keywords);
}

PyMethodDef methods[] = {
    {"_format_iso", reinterpret_cast<PyCFunction>(tsx::format_timestamp<tsx::FormatMode::extended>), METH_FASTCALL, nullptr},
    {"_format_iso_basic", reinterpret_cast<PyCFunction>(tsx::format_timestamp<tsx::FormatMode::basic>), METH_FASTCALL, nullptr},
    {"_format_iso_date", reinterpret_cast<PyCFunction>(tsx::format_timestamp<tsx::FormatMode::date>), METH_FASTCALL, nullptr},
    {"_format_iso_utc", reinterpret_cast<PyCFunction>(tsx::format_timestamp<tsx::FormatMode::utc>), METH_FASTCALL, nullptr},
    {"parse_iso_ns", reinterpret_cast<PyCFunction>(parse_scalar<tsx::nanos_per_second>), METH_FASTCALL | METH_KEYWORDS,
     "parse_iso_ns($module, /, text, *, utc=True)\n--\n\nReturn epoch nanoseconds with up to nine period-separated clock fraction digits.\n"
     "A comma or longer clock fraction uses the legacy parser's microsecond precision."},
    {"parse_iso_ns_strict", reinterpret_cast<PyCFunction>(parse_strict), METH_FASTCALL | METH_KEYWORDS,
     "parse_iso_ns_strict($module, /, text)\n--\n\nReturn epoch nanoseconds for an ISO timestamp with an explicit UTC offset."},
    {"parse_iso_us", reinterpret_cast<PyCFunction>(parse_scalar<1000000>), METH_FASTCALL | METH_KEYWORDS,
     "parse_iso_us($module, /, text, *, utc=True)\n--\n\nReturn epoch microseconds rounded down after UTC normalization."},
    {"parse_iso_ms", reinterpret_cast<PyCFunction>(parse_scalar<1000>), METH_FASTCALL | METH_KEYWORDS,
     "parse_iso_ms($module, /, text, *, utc=True)\n--\n\nReturn epoch milliseconds rounded down after UTC normalization."},
    {"parse_iso_s", reinterpret_cast<PyCFunction>(parse_scalar<1>), METH_FASTCALL | METH_KEYWORDS,
     "parse_iso_s($module, /, text, *, utc=True)\n--\n\nReturn epoch seconds rounded down after UTC normalization."},
    {"_parse_rounded_units", reinterpret_cast<PyCFunction>(parse_rounded_units), METH_FASTCALL, nullptr},
    {nullptr, nullptr, 0, nullptr},
};

PyModuleDef_Slot slots[] = {
#if PY_VERSION_HEX >= 0x030D0000
    {Py_mod_gil, Py_MOD_GIL_NOT_USED},
#endif
    {0, nullptr},
};

PyModuleDef module = {
    PyModuleDef_HEAD_INIT, "_iso_native", nullptr, 0, methods, slots, nullptr, nullptr, nullptr,
};

}  // namespace

PyMODINIT_FUNC PyInit__iso_native() {
    return PyModuleDef_Init(&module);
}
