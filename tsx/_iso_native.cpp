#define PY_SSIZE_T_CLEAN
#include <Python.h>

#include "_iso_parser.h"

namespace {

struct ModuleState {
    PyObject* int_new;
};

template <std::int64_t units_per_second>
int parse_text(PyObject* text, PyObject* utc, std::int64_t& value) {
    // Keep coercions, Unicode, and string subclasses on the Python compatibility path.
    if (!PyUnicode_CheckExact(text) || !PyUnicode_IS_ASCII(text) || !PyBool_Check(utc)) {
        return 0;
    }

    Py_ssize_t length;
    const char* buffer = PyUnicode_AsUTF8AndSize(text, &length);
    if (buffer == nullptr) {
        return -1;
    }

    tsx::IsoInstant instant;
    if (tsx::parse_iso(buffer, static_cast<std::size_t>(length), instant) != tsx::ParseStatus::parsed
        || (utc == Py_False && !instant.has_offset)) {
        return 0;
    }
    return tsx::convert_units<units_per_second>(instant, value) ? 1 : 0;
}

template <std::int64_t units_per_second>
PyObject* parse_scalar(PyObject*, PyObject* const* args, Py_ssize_t positional_count, PyObject* keywords) {
    if (positional_count == 1) {
        PyObject* utc = Py_True;
        const bool utc_keyword = keywords != nullptr && PyTuple_GET_SIZE(keywords) == 1
            && PyUnicode_CompareWithASCIIString(PyTuple_GET_ITEM(keywords, 0), "utc") == 0;
        if (keywords == nullptr || utc_keyword) {
            if (utc_keyword) {
                utc = args[1];
            }
            std::int64_t value;
            const int status = parse_text<units_per_second>(args[0], utc, value);
            if (status != 0) {
                return status > 0 ? PyLong_FromLongLong(value) : nullptr;
            }
        }
    }

    const char* name = units_per_second == tsx::nanos_per_second ? "parse_iso_ns"
        : units_per_second == 1000000 ? "parse_iso_us" : units_per_second == 1000 ? "parse_iso_ms" : "parse_iso_s";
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

PyObject* parse_tsns(PyObject* module, PyObject* const* args, Py_ssize_t nargs) {
    if (nargs != 3) {
        PyErr_SetString(PyExc_TypeError, "parse_tsns requires a type, text and utc");
        return nullptr;
    }

    std::int64_t value;
    const int status = parse_text<tsx::nanos_per_second>(args[1], args[2], value);
    if (status < 0) {
        return nullptr;
    }
    if (status == 0) {
        Py_RETURN_NONE;
    }

    const auto* state = static_cast<ModuleState*>(PyModule_GetState(module));
    if (state == nullptr || state->int_new == nullptr) {
        PyErr_SetString(PyExc_RuntimeError, "ISO parser module is not initialized");
        return nullptr;
    }
    PyObject* number = PyLong_FromLongLong(value);
    if (number == nullptr) {
        return nullptr;
    }
    // int.__new__ validates the subtype and invokes the C slot without dispatching to the subtype's __new__.
    PyObject* constructor_args[] = {args[0], number};
    PyObject* result = PyObject_Vectorcall(state->int_new, constructor_args, 2, nullptr);
    Py_DECREF(number);
    return result;
}

int initialize_module(PyObject* module) {
    auto* state = static_cast<ModuleState*>(PyModule_GetState(module));
    if (state->int_new == nullptr) {
        state->int_new = PyObject_GetAttrString(reinterpret_cast<PyObject*>(&PyLong_Type), "__new__");
    }
    return state->int_new == nullptr ? -1 : 0;
}

int traverse_module(PyObject* module, visitproc visit, void* arg) {
    auto* state = static_cast<ModuleState*>(PyModule_GetState(module));
    if (state != nullptr) {
        Py_VISIT(state->int_new);
    }
    return 0;
}

int clear_module(PyObject* module) {
    auto* state = static_cast<ModuleState*>(PyModule_GetState(module));
    if (state != nullptr) {
        Py_CLEAR(state->int_new);
    }
    return 0;
}

void free_module(void* module) {
    clear_module(static_cast<PyObject*>(module));
}

PyMethodDef methods[] = {
    {"parse_iso_ns", reinterpret_cast<PyCFunction>(parse_scalar<tsx::nanos_per_second>), METH_FASTCALL | METH_KEYWORDS,
     "parse_iso_ns($module, /, text, *, utc=True)\n--\n\nReturn epoch nanoseconds using iTSns.from_iso timezone semantics."},
    {"parse_iso_us", reinterpret_cast<PyCFunction>(parse_scalar<1000000>), METH_FASTCALL | METH_KEYWORDS,
     "parse_iso_us($module, /, text, *, utc=True)\n--\n\nReturn epoch microseconds rounded down after UTC normalization."},
    {"parse_iso_ms", reinterpret_cast<PyCFunction>(parse_scalar<1000>), METH_FASTCALL | METH_KEYWORDS,
     "parse_iso_ms($module, /, text, *, utc=True)\n--\n\nReturn epoch milliseconds rounded down after UTC normalization."},
    {"parse_iso_s", reinterpret_cast<PyCFunction>(parse_scalar<1>), METH_FASTCALL | METH_KEYWORDS,
     "parse_iso_s($module, /, text, *, utc=True)\n--\n\nReturn epoch seconds rounded down after UTC normalization."},
    {"parse_tsns", reinterpret_cast<PyCFunction>(parse_tsns), METH_FASTCALL, nullptr},
    {nullptr, nullptr, 0, nullptr},
};

PyModuleDef_Slot slots[] = {
    {Py_mod_exec, reinterpret_cast<void*>(initialize_module)},
#if PY_VERSION_HEX >= 0x030D0000
    {Py_mod_gil, Py_MOD_GIL_NOT_USED},
#endif
    {0, nullptr},
};

PyModuleDef module = {
    PyModuleDef_HEAD_INIT, "_iso_native", nullptr, sizeof(ModuleState), methods, slots, traverse_module, clear_module, free_module,
};

}  // namespace

PyMODINIT_FUNC PyInit__iso_native() {
    return PyModuleDef_Init(&module);
}
