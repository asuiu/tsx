#define PY_SSIZE_T_CLEAN
#include <Python.h>

#include "_iso_python.h"

namespace {

PyObject* new_timestamp(PyTypeObject* type, PyObject* args, PyObject* keywords);

PyTypeObject constructor_type = [] {
    PyTypeObject type = {PyVarObject_HEAD_INIT(nullptr, 0)};
    type.tp_name = "tsx._timestamp_native._TimestampConstructor";
    type.tp_flags = Py_TPFLAGS_DEFAULT | Py_TPFLAGS_BASETYPE;
    type.tp_base = &PyLong_Type;
    type.tp_new = new_timestamp;
    return type;
}();

PyObject* allocate_int_subtype(PyTypeObject* type, PyObject* args) {
    if (!PyType_HasFeature(type, Py_TPFLAGS_LONG_SUBCLASS)) {
        PyErr_SetString(PyExc_TypeError, "timestamp constructor requires an int subtype");
        return nullptr;
    }
    // int.__new__ rejects types with their own native constructor slot. This slot
    // receives a validated int subtype and initializes its inherited int storage.
    const auto allocate = reinterpret_cast<newfunc>(PyType_GetSlot(&PyLong_Type, Py_tp_new));
    return allocate(type, args, nullptr);
}

PyObject* allocate_timestamp(PyTypeObject* type, PyObject* value) {
    PyObject* args = PyTuple_Pack(1, value);
    if (args == nullptr) {
        return nullptr;
    }
    PyObject* result = allocate_int_subtype(type, args);
    Py_DECREF(args);
    return result;
}

PyObject* parse_timestamp_text(PyTypeObject* type, PyObject* text, PyObject* utc) {
    std::int64_t value;
    const int status = tsx::parse_python_text<tsx::nanos_per_second>(text, utc, value);
    if (status < 0) {
        return nullptr;
    }
    if (status == 0) {
        Py_RETURN_NONE;
    }

    PyObject* number = PyLong_FromLongLong(value);
    if (number == nullptr) {
        return nullptr;
    }
    PyObject* timestamp = allocate_timestamp(type, number);
    Py_DECREF(number);
    return timestamp;
}

PyObject* resolve_timestamp(PyTypeObject* type, PyObject* input, PyObject* utc) {
    PyObject* resolver = PyObject_GetAttrString(reinterpret_cast<PyObject*>(type), "_resolve_constructor_value");
    if (resolver == nullptr) {
        return nullptr;
    }
    PyObject* args[] = {input, utc};
    PyObject* resolved = PyObject_Vectorcall(resolver, args, 2, nullptr);
    Py_DECREF(resolver);
    if (resolved == nullptr) {
        return nullptr;
    }
    if (!PyTuple_Check(resolved) || PyTuple_GET_SIZE(resolved) != 2) {
        Py_DECREF(resolved);
        PyErr_SetString(PyExc_TypeError, "timestamp conversion must return a value and passthrough flag");
        return nullptr;
    }
    PyObject* value = PyTuple_GET_ITEM(resolved, 0);
    PyObject* timestamp = PyTuple_GET_ITEM(resolved, 1) == Py_True ? Py_NewRef(value) : allocate_timestamp(type, value);
    Py_DECREF(resolved);
    return timestamp;
}

int directly_inherits_constructor(PyTypeObject* type) {
#if defined(Py_GIL_DISABLED) && PY_VERSION_HEX < 0x030F00F0
    // Older free-threaded runtimes can write tp_base concurrently with a slot read.
    PyObject* bases = PyObject_GetAttrString(reinterpret_cast<PyObject*>(type), "__bases__");
    if (bases == nullptr) {
        return -1;
    }
    const bool direct = PyTuple_CheckExact(bases) && PyTuple_GET_SIZE(bases) > 0
        && PyTuple_GET_ITEM(bases, 0) == reinterpret_cast<PyObject*>(&constructor_type);
    Py_DECREF(bases);
    return direct;
#else
    // The immediate base can change concurrently. Compare its address without dereferencing it.
    return PyType_GetSlot(type, Py_tp_base) == &constructor_type;
#endif
}

PyObject* new_timestamp(PyTypeObject* type, PyObject* args, PyObject* keywords) {
    PyObject* input;
    PyObject* utc = Py_True;
    const Py_ssize_t nargs = PyTuple_GET_SIZE(args);
    if (keywords == nullptr && (nargs == 1 || nargs == 2)) {
        input = PyTuple_GET_ITEM(args, 0);
        if (nargs == 2) {
            utc = PyTuple_GET_ITEM(args, 1);
        }
    } else {
        const char* names[] = {"ts", "utc", nullptr};
        if (!PyArg_ParseTupleAndKeywords(args, keywords, "O|O:iTSns", const_cast<char**>(names), &input, &utc)) {
            return nullptr;
        }
    }

    if (PyLong_CheckExact(input) || PyBool_Check(input)) {
        if (keywords == nullptr && nargs == 1) {
            return allocate_int_subtype(type, args);
        }
        return allocate_timestamp(type, input);
    }
    // Python subclasses may override the legacy parser methods.
    if (PyUnicode_CheckExact(input)) {
        const int direct = directly_inherits_constructor(type);
        if (direct < 0) {
            return nullptr;
        }
        if (direct) {
            PyObject* parsed = parse_timestamp_text(type, input, utc);
            if (parsed != Py_None) {
                return parsed;
            }
            Py_DECREF(parsed);
        }
    }
    return resolve_timestamp(type, input, utc);
}

PyObject* parse_timestamp(PyObject*, PyObject* const* args, Py_ssize_t nargs) {
    if (nargs != 3 || !PyType_Check(args[0])) {
        PyErr_SetString(PyExc_TypeError, "timestamp parser requires a timestamp type, text and utc");
        return nullptr;
    }
    auto* type = reinterpret_cast<PyTypeObject*>(args[0]);
    const int direct = directly_inherits_constructor(type);
    if (direct < 0) {
        return nullptr;
    }
    if (!direct) {
        PyErr_SetString(PyExc_TypeError, "timestamp type must directly inherit the native constructor");
        return nullptr;
    }
    return parse_timestamp_text(type, args[1], args[2]);
}

PyObject* reconstruct_timestamp(PyObject*, PyObject* args) {
    PyObject* cls;
    PyObject* value;
    if (!PyArg_ParseTuple(args, "OO:_reconstruct_timestamp", &cls, &value)) {
        return nullptr;
    }
    if (!PyType_Check(cls) || !PyLong_CheckExact(value)) {
        PyErr_SetString(PyExc_TypeError, "timestamp reconstruction requires a timestamp type and an int");
        return nullptr;
    }
    auto* type = reinterpret_cast<PyTypeObject*>(cls);
    if (!PyType_IsSubtype(type, &constructor_type)) {
        PyErr_SetString(PyExc_TypeError, "timestamp type must inherit the native constructor");
        return nullptr;
    }
    return allocate_timestamp(type, value);
}

int initialize_module(PyObject* extension) {
    // The immutable constructor base has no interpreter-specific state. Serialize preparation
    // because separate interpreters can initialize their module objects concurrently.
#if PY_VERSION_HEX >= 0x030D0000
    static PyMutex type_mutex = {};
    PyMutex_Lock(&type_mutex);
#endif
    const int status = PyType_Ready(&constructor_type);
#if PY_VERSION_HEX >= 0x030D0000
    PyMutex_Unlock(&type_mutex);
#endif
    if (status < 0) {
        return -1;
    }
    return PyModule_AddObjectRef(extension, "_TimestampConstructor", reinterpret_cast<PyObject*>(&constructor_type));
}

PyMethodDef methods[] = {
    {"_parse_timestamp", reinterpret_cast<PyCFunction>(parse_timestamp), METH_FASTCALL, nullptr},
    {"_reconstruct_timestamp", reconstruct_timestamp, METH_VARARGS, nullptr},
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
    PyModuleDef_HEAD_INIT, "_timestamp_native", nullptr, 0, methods, slots, nullptr, nullptr, nullptr,
};

}  // namespace

PyMODINIT_FUNC PyInit__timestamp_native() {
    return PyModuleDef_Init(&module);
}
