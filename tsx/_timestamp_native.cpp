#define PY_SSIZE_T_CLEAN
#include <Python.h>

#include <atomic>
#include <cstring>

#include "_iso_format.h"
#include "_iso_python.h"

namespace {

extern PyModuleDef module;

template <int digits>
PyObject* new_timestamp(PyTypeObject* type, PyObject* args, PyObject* keywords);

template <int digits>
PyObject* from_iso(PyObject* cls, PyObject* const* args, Py_ssize_t nargs, PyObject* keywords);
template <bool basic, bool nanosecond_default>
PyObject* format_iso_compat(PyObject* self, PyObject* separator, PyObject* option);

template <int digits, bool basic, bool alias = false>
PyObject* format_iso(PyObject* self, PyObject* const* args, Py_ssize_t nargs, PyObject* keywords) {
    constexpr auto mode = basic ? tsx::FormatMode::basic : tsx::FormatMode::extended;
    constexpr std::int64_t units = digits == 0 ? 1 : digits == 3 ? 1000 : digits == 6 ? 1000000 : tsx::nanos_per_second;
    constexpr bool nanosecond_default = digits == 9 && !basic && !alias;
    constexpr const char* name = basic ? "iso_basic" : alias ? "iso" : "isoformat";
    constexpr bool default_zulu = !basic || digits != 0;
    if (nargs == 0 && (keywords == nullptr || PyTuple_GET_SIZE(keywords) == 0)) {
        constexpr auto timespec = nanosecond_default ? tsx::Timespec::nanoseconds : tsx::Timespec::automatic;
        PyObject* result = tsx::write_iso_timestamp<mode>(self, units, digits, basic ? '-' : 'T', timespec, default_zulu);
        if (result != Py_None) {
            return result;
        }
        Py_DECREF(result);
        return format_iso_compat<basic, nanosecond_default>(self, nullptr, nullptr);
    }

    if (nargs > 2) {
        PyErr_Format(PyExc_TypeError, "%s() takes at most 2 positional arguments", name);
        return nullptr;
    }
    PyObject* separator = nargs > 0 ? args[0] : nullptr;
    PyObject* option = nargs > 1 ? args[1] : nullptr;
    if (keywords != nullptr) {
        const auto count = PyTuple_GET_SIZE(keywords);
        for (Py_ssize_t i = 0; i < count; ++i) {
            PyObject* key = PyTuple_GET_ITEM(keywords, i);
            PyObject** destination;
            if (PyUnicode_CompareWithASCIIString(key, "sep") == 0) {
                destination = &separator;
            } else if (PyUnicode_CompareWithASCIIString(key, basic ? "use_zulu" : "timespec") == 0) {
                destination = &option;
            } else {
                PyErr_Format(PyExc_TypeError, "%s() got an unexpected keyword argument '%U'", name, key);
                return nullptr;
            }
            if (*destination != nullptr) {
                PyErr_Format(PyExc_TypeError, "%s() got multiple values for argument '%U'", name, key);
                return nullptr;
            }
            *destination = args[nargs + i];
        }
    }
    if (basic && option == nullptr) {
        option = default_zulu ? Py_True : Py_False;
    } else if (nanosecond_default && option != nullptr && !PyUnicode_CheckExact(option)) {
        return format_iso_compat<basic, nanosecond_default>(self, separator, option);
    }

    PyObject* result = tsx::format_units<mode, nanosecond_default>(self, units, digits, separator, option);
    if (result != Py_None) {
        return result;
    }
    Py_DECREF(result);

    return format_iso_compat<basic, nanosecond_default>(self, separator, option);
}

template <int digits>
PyMethodDef constructor_methods[] = {
    {"from_iso", reinterpret_cast<PyCFunction>(from_iso<digits>), METH_CLASS | METH_FASTCALL | METH_KEYWORDS,
     "from_iso($type, /, ts, utc=True)\n--\n\nParse an ISO timestamp at this type's precision."},
    {"isoformat", reinterpret_cast<PyCFunction>(format_iso<digits, false>), METH_FASTCALL | METH_KEYWORDS,
     "isoformat($self, /, sep='T', timespec='auto')\n--\n\nFormat the timestamp as an ISO date and time."},
    {"iso", reinterpret_cast<PyCFunction>(format_iso<digits, false, true>), METH_FASTCALL | METH_KEYWORDS,
     "iso($self, /, sep='T', timespec='auto')\n--\n\nFormat the timestamp as an ISO date and time."},
    {"iso_basic", reinterpret_cast<PyCFunction>(format_iso<digits, true>), METH_FASTCALL | METH_KEYWORDS,
     digits == 0 ? "iso_basic($self, /, sep='-', use_zulu=False)\n--\n\nFormat a basic ISO timestamp."
                 : "iso_basic($self, /, sep='-', use_zulu=True)\n--\n\nFormat a basic ISO timestamp."},
    {nullptr, nullptr, 0, nullptr},
};

template <int digits>
PyObject* compare_timestamp(PyObject* self, PyObject* other, int operation);

#ifdef TSX_PORTABLE_PYTHON
PyObject* timestamp_int(PyObject* self) {
#ifdef GRAALVM_PYTHON
    return tsx::int_payload(self);
#else
    return PyNumber_Index(self);
#endif
}

Py_hash_t timestamp_hash(PyObject* self) {
    PyObject* integer = timestamp_int(self);
    if (integer == nullptr) {
        return -1;
    }
    const Py_hash_t result = PyObject_Hash(integer);
    Py_DECREF(integer);
    return result;
}
#endif

template <int digits>
int add_constructor_type(PyObject* module, const char* name, const char* qualified_name) {
#ifdef PYPY_VERSION
    // cpyext gives spec-created types a dictionary unless __slots__ is present
    // before type initialization. Supply the namespace to PyType_Ready.
    static PyNumberMethods number = {};
    static PyTypeObject type = {PyVarObject_HEAD_INIT(nullptr, 0)};
    if (!PyType_HasFeature(&type, Py_TPFLAGS_READY)) {
        number.nb_int = timestamp_int;
        type.tp_name = qualified_name;
        type.tp_basicsize = PyLong_Type.tp_basicsize;
        type.tp_base = &PyLong_Type;
        type.tp_new = new_timestamp<digits>;
        type.tp_methods = constructor_methods<digits>;
        type.tp_richcompare = compare_timestamp<digits>;
        type.tp_hash = timestamp_hash;
        type.tp_as_number = &number;
        type.tp_flags = Py_TPFLAGS_DEFAULT | Py_TPFLAGS_BASETYPE;
        PyObject* slots = PyTuple_New(0);
        type.tp_dict = PyDict_New();
        const int status = slots != nullptr && type.tp_dict != nullptr
            ? PyDict_SetItemString(type.tp_dict, "__slots__", slots) : -1;
        Py_XDECREF(slots);
        if (status < 0 || PyType_Ready(&type) < 0) {
            return -1;
        }
    }
    return PyModule_AddObjectRef(module, name, reinterpret_cast<PyObject*>(&type));
#else
    static PyType_Slot slots[] = {
        {Py_tp_base, &PyLong_Type},
        {Py_tp_new, reinterpret_cast<void*>(new_timestamp<digits>)},
        {Py_tp_methods, constructor_methods<digits>},
        {Py_tp_richcompare, reinterpret_cast<void*>(compare_timestamp<digits>)},
#ifdef TSX_PORTABLE_PYTHON
        {Py_tp_hash, reinterpret_cast<void*>(timestamp_hash)},
        {Py_nb_int, reinterpret_cast<void*>(timestamp_int)},
#else
        {Py_tp_hash, reinterpret_cast<void*>(PyLong_Type.tp_hash)},
        {Py_nb_int, reinterpret_cast<void*>(PyLong_Type.tp_as_number->nb_int)},
#endif
        {0, nullptr},
    };
    PyType_Spec spec = {qualified_name, 0, 0, Py_TPFLAGS_DEFAULT | Py_TPFLAGS_BASETYPE | Py_TPFLAGS_IMMUTABLETYPE, slots};
    PyObject* type = PyType_FromModuleAndSpec(module, &spec, nullptr);
    if (type == nullptr) {
        return -1;
    }
    const int status = PyModule_AddObjectRef(module, name, type);
    Py_DECREF(type);
    return status;
#endif
}

constexpr char numpy_types_key[] = "tsx._timestamp_native.numpy_int64_types";
std::atomic<std::uint64_t> numpy_types_generation{0};

PyObject* interpreter_dict() {
#ifdef TSX_PORTABLE_PYTHON
    // GraalPy does not expose a usable interpreter-state dictionary here.
    PyObject* native = PyDict_GetItemString(PyImport_GetModuleDict(), "tsx._timestamp_native");
    if (native == nullptr || !PyModule_Check(native)) {
        PyErr_SetString(PyExc_RuntimeError, "tsx native module is not registered");
        return nullptr;
    }
    return PyModule_GetDict(native);
#else
    PyObject* dict = PyInterpreterState_GetDict(PyInterpreterState_Get());
    if (dict == nullptr && !PyErr_Occurred()) {
        PyErr_NoMemory();
    }
    return dict;
#endif
}

std::uintptr_t interpreter_id() {
#ifdef TSX_PORTABLE_PYTHON
    return reinterpret_cast<std::uintptr_t>(PyImport_GetModuleDict());
#else
    return reinterpret_cast<std::uintptr_t>(PyInterpreterState_Get());
#endif
}

int get_dict_item_ref(PyObject* dict, const char* name, PyObject** value) {
#if PY_VERSION_HEX >= 0x030D0000
    return PyDict_GetItemStringRef(dict, name, value);
#else
    PyObject* key = PyUnicode_FromString(name);
    if (key == nullptr) {
        return -1;
    }
    *value = Py_XNewRef(PyDict_GetItemWithError(dict, key));
    Py_DECREF(key);
    return *value != nullptr ? 1 : (PyErr_Occurred() ? -1 : 0);
#endif
}

constexpr char conversion_key[] = "tsx._timestamp_native.conversion";
enum Conversion { seconds_type, milliseconds_type, microseconds_type, nanoseconds_type, float_timestamp_type,
    integral_type, number_type, round_number, datetime_format, basic_format,
    default_separator, default_basic_separator, nanosecond_modes, comparison_check, conversion_count };
std::atomic<std::uint64_t> conversion_generation{0};
constexpr long units_per_second[] = {1, 1000, 1000000, 1000000000};

PyObject* configure_conversion(PyObject*, PyObject* config) {
    if (!PyTuple_CheckExact(config) || PyTuple_GET_SIZE(config) != conversion_count) {
        PyErr_SetString(PyExc_TypeError, "invalid timestamp conversion configuration");
        return nullptr;
    }
    PyObject* dict = interpreter_dict();
    if (dict == nullptr || PyDict_SetItemString(dict, conversion_key, config) < 0) {
        return nullptr;
    }
    conversion_generation.fetch_add(1, std::memory_order_release);
    Py_RETURN_NONE;
}

PyObject* conversion_config() {
    PyObject* dict = interpreter_dict();
    if (dict == nullptr) {
        return nullptr;
    }
    PyObject* config;
    const int found = get_dict_item_ref(dict, conversion_key, &config);
    if (found == 0) {
        PyErr_SetString(PyExc_RuntimeError, "timestamp conversions have not been initialized");
    }
    return found > 0 ? config : nullptr;
}

long timestamp_units(PyTypeObject* type) {
    struct Cache {
        std::uintptr_t interpreter;
        std::uint64_t generation;
        std::uintptr_t types[4];
    };
    thread_local Cache cache{};
    const auto interpreter = interpreter_id();
    const auto generation = conversion_generation.load(std::memory_order_acquire);
    if (cache.interpreter != interpreter || cache.generation != generation) {
        PyObject* config = conversion_config();
        if (config == nullptr) {
            return -1;
        }
        cache.interpreter = interpreter;
        cache.generation = generation;
        for (int i = seconds_type; i <= nanoseconds_type; ++i) {
            cache.types[i] = reinterpret_cast<std::uintptr_t>(PyTuple_GET_ITEM(config, i));
        }
        Py_DECREF(config);
    }
    const auto address = reinterpret_cast<std::uintptr_t>(type);
    for (int i = seconds_type; i <= nanoseconds_type; ++i) {
        if (cache.types[i] == address) {
            return units_per_second[i];
        }
    }
    return 0;
}

PyObject* compare_ints(PyObject* self, PyObject* other, int operation) {
#ifdef TSX_PORTABLE_PYTHON
    // The int slot can be a dispatch trampoline on non-CPython runtimes.
    if (!PyLong_Check(other)) {
        Py_RETURN_NOTIMPLEMENTED;
    }
    PyObject* left = timestamp_int(self);
    if (left == nullptr) {
        return nullptr;
    }
    PyObject* right = timestamp_int(other);
    PyObject* result = right == nullptr ? nullptr : PyObject_RichCompare(left, right, operation);
    Py_DECREF(left);
    Py_XDECREF(right);
    return result;
#else
    return PyLong_Type.tp_richcompare(self, other, operation);
#endif
}

template <int digits>
PyObject* compare_timestamp(PyObject* self, PyObject* other, int operation) {
    if (PyLong_CheckExact(other) || Py_IS_TYPE(other, Py_TYPE(self))) {
        return compare_ints(self, other, operation);
    }
    if (PyLong_Check(other)) {
        const long units = timestamp_units(Py_TYPE(other));
        if (units < 0) {
            return nullptr;
        }
        if (units != 0 && units != units_per_second[digits / 3]) {
            PyErr_SetString(PyExc_TypeError, "cannot compare timestamps in different units; convert to a common unit first");
            return nullptr;
        }
    }
    // Preserve the public base class rules for float timestamps and third-party types.
    PyObject* config = conversion_config();
    if (config == nullptr) {
        return nullptr;
    }
    PyObject* args[] = {self, other};
    PyObject* checked = PyObject_Vectorcall(PyTuple_GET_ITEM(config, comparison_check), args, 2, nullptr);
    Py_DECREF(config);
    if (checked == nullptr) {
        return nullptr;
    }
    Py_DECREF(checked);
    return compare_ints(self, other, operation);
}

template <bool basic, bool nanosecond_default>
PyObject* format_iso_compat(PyObject* self, PyObject* separator, PyObject* option) {
    PyObject* config = conversion_config();
    if (config == nullptr) {
        return nullptr;
    }
    PyObject* modes = PyTuple_GET_ITEM(config, nanosecond_modes);
    // Match Python's tuple membership for timespec objects with custom equality.
    if (nanosecond_default && option != nullptr && !PyUnicode_CheckExact(option)) {
        const int use_ns = PySequence_Contains(modes, option);
        if (use_ns < 0) {
            Py_DECREF(config);
            return nullptr;
        }
        PyObject* native_option = use_ns ? PyTuple_GET_ITEM(modes, 1) : option;
        PyObject* result = tsx::format_units<tsx::FormatMode::extended>(self, tsx::nanos_per_second, 9, separator, native_option);
        if (result != Py_None) {
            Py_DECREF(config);
            return result;
        }
        Py_DECREF(result);
    }

    if (separator == nullptr) {
        separator = PyTuple_GET_ITEM(config, basic ? default_basic_separator : default_separator);
    }
    if (option == nullptr) {
        option = basic ? Py_False : PyTuple_GET_ITEM(modes, 0);
    }
    PyObject* args[] = {self, separator, option};
    PyObject* result = PyObject_Vectorcall(PyTuple_GET_ITEM(config, basic ? basic_format : datetime_format), args, 3, nullptr);
    Py_DECREF(config);
    return result;
}

int get_numpy_types(PyObject* interpreter, PyObject** types) {
    const int cached = get_dict_item_ref(interpreter, numpy_types_key, types);
    if (cached != 0) {
        return cached;
    }

    // Read the module dictionary directly so a missing or partially initialized
    // NumPy never triggers an import or acquires its import lock.
    PyObject* numpy;
    const int imported = get_dict_item_ref(PyImport_GetModuleDict(), "numpy", &numpy);
    if (imported <= 0) {
        return imported;
    }
    if (!PyModule_Check(numpy)) {
        Py_DECREF(numpy);
        return 0;
    }
    PyObject* int64 = nullptr;
    PyObject* longlong = nullptr;
    PyObject* namespace_dict = PyModule_GetDict(numpy);
    int found = get_dict_item_ref(namespace_dict, "int64", &int64);
    if (found > 0) {
        found = get_dict_item_ref(namespace_dict, "longlong", &longlong);
    }
    Py_DECREF(numpy);
    if (found > 0 && (!PyType_Check(int64) || !PyType_Check(longlong))) {
        found = 0;
    }
    PyObject* discovered = found > 0 ? PyTuple_Pack(2, int64, longlong) : nullptr;
    Py_XDECREF(int64);
    Py_XDECREF(longlong);
    if (discovered == nullptr) {
        return found > 0 ? -1 : found;
    }

    PyObject* key = PyUnicode_FromString(numpy_types_key);
    int saved = -1;
    if (key != nullptr) {
        // Retain the first published pair for this interpreter's lifetime.
#if PY_VERSION_HEX >= 0x030D0000
        saved = PyDict_SetDefaultRef(interpreter, key, discovered, types);
#else
        *types = Py_XNewRef(PyDict_SetDefault(interpreter, key, discovered));
        saved = *types == nullptr ? -1 : 0;
#endif
    }
    Py_XDECREF(key);
    Py_DECREF(discovered);
    return saved < 0 ? -1 : 1;
}

int is_numpy_int64(PyTypeObject* type) {
    struct Cache {
        std::uintptr_t interpreter;
        std::uint64_t generation;
        std::uintptr_t int64;
        std::uintptr_t longlong;
    };
    thread_local Cache cache{};
    const auto interpreter = interpreter_id();
    const auto generation = numpy_types_generation.load(std::memory_order_acquire);
    if (cache.interpreter != interpreter || cache.generation != generation) {
        PyObject* dict = interpreter_dict();
        if (dict == nullptr) {
            return -1;
        }
        PyObject* types;
        const int found = get_numpy_types(dict, &types);
        if (found <= 0) {
            return found;
        }
        // The interpreter retains both types. The cache only compares addresses;
        // a new module initialization also invalidates caches after interpreter reuse.
        cache = {
            interpreter, generation,
            reinterpret_cast<std::uintptr_t>(PyTuple_GET_ITEM(types, 0)),
            reinterpret_cast<std::uintptr_t>(PyTuple_GET_ITEM(types, 1)),
        };
        Py_DECREF(types);
    }
    const auto input_type = reinterpret_cast<std::uintptr_t>(type);
    return input_type == cache.int64 || input_type == cache.longlong;
}

PyObject* allocate_int_subtype(PyTypeObject* type, PyObject* args) {
    if (!PyType_HasFeature(type, Py_TPFLAGS_LONG_SUBCLASS)) {
        PyErr_SetString(PyExc_TypeError, "timestamp constructor requires an int subtype");
        return nullptr;
    }
    // Initialize the inherited Python integer storage without narrowing the value.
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

PyObject* allocate_rounded_float(PyTypeObject* type, double input) {
    double whole;
    const double fraction = std::modf(input, &whole);
    if (std::abs(fraction) > 0.5 || (std::abs(fraction) == 0.5 && std::fmod(whole, 2.0) != 0.0)) {
        whole += std::copysign(1.0, fraction);
    }
    PyObject* value = PyLong_FromDouble(whole);
    if (value == nullptr) {
        return nullptr;
    }
    PyObject* timestamp = allocate_timestamp(type, value);
    Py_DECREF(value);
    return timestamp;
}

PyObject* parse_nanoseconds(PyObject* text, PyObject* utc) {
    tsx::IsoInstant instant;
    const int status = tsx::parse_python_text(text, utc, instant, true);
    if (status < 0) {
        return nullptr;
    }
    if (status == 0) {
        Py_RETURN_NONE;
    }

    return tsx::instant_nanoseconds(instant);
}

template <int digits, bool factory>
PyObject* parse_timestamp_text(PyTypeObject* type, PyObject* text, PyObject* utc) {
    PyObject* number;
    if (digits == 9) {
        number = parse_nanoseconds(text, utc);
    } else {
        tsx::IsoInstant instant;
        const int status = tsx::parse_python_text(text, utc, instant);
        if (status < 0) {
            return nullptr;
        }
        if (status == 0) {
            Py_RETURN_NONE;
        }
        const auto value = digits == 6 && !factory
            ? instant.seconds * 1000000 + instant.nanoseconds / 1000
            : tsx::round_datetime_units<digits>(instant);
        number = PyLong_FromLongLong(value);
    }
    if (number == nullptr || number == Py_None) {
        return number;
    }
    PyObject* timestamp = allocate_timestamp(type, number);
    Py_DECREF(number);
    return timestamp;
}

PyObject* multiply_units(PyObject* value, long multiplier) {
    PyObject* scale = PyLong_FromLong(multiplier);
    if (scale == nullptr) {
        return nullptr;
    }
    PyObject* result = PyNumber_Multiply(value, scale);
    Py_DECREF(scale);
    return result;
}

PyObject* multiply_by_class_units(PyObject* cls, PyObject* seconds) {
    PyObject* scale = PyObject_GetAttrString(cls, "UNITS_IN_SEC");
    if (scale == nullptr) {
        return nullptr;
    }
    PyObject* result = PyNumber_Multiply(seconds, scale);
    Py_DECREF(scale);
    return result;
}

PyObject* convert_integer_units(PyTypeObject* type, PyObject* value, long source_units, long target_units) {
    if (target_units > source_units) {
        PyObject* scaled = multiply_units(value, target_units / source_units);
        if (scaled == nullptr) {
            return nullptr;
        }
        PyObject* timestamp = allocate_timestamp(type, scaled);
        Py_DECREF(scaled);
        return timestamp;
    }
    if (target_units == source_units) {
        return allocate_timestamp(type, value);
    }
    PyObject* divisor = PyLong_FromLong(source_units / target_units);
    if (divisor == nullptr) {
        return nullptr;
    }
    // Keep Python's integer true-division rounding before half-even rounding to the target unit.
    PyObject* divided = PyNumber_TrueDivide(value, divisor);
    Py_DECREF(divisor);
    if (divided == nullptr) {
        return nullptr;
    }
    const double number = PyFloat_AsDouble(divided);
    Py_DECREF(divided);
    return number == -1.0 && PyErr_Occurred() ? nullptr : allocate_rounded_float(type, number);
}

PyObject* resolve_constructor_text(PyObject* cls, PyObject* input, PyObject* utc, bool check_fraction) {
    if (check_fraction) {
        PyObject* pattern = PyObject_GetAttrString(cls, "RE_NS_ISO");
        if (pattern == nullptr) {
            return nullptr;
        }
        PyObject* match = PyObject_CallMethod(pattern, "match", "O", input);
        Py_DECREF(pattern);
        if (match == nullptr) {
            return nullptr;
        }
        const int has_nanoseconds = PyObject_IsTrue(match);
        Py_DECREF(match);
        if (has_nanoseconds != 0) {
            return has_nanoseconds > 0 ? PyObject_CallMethod(cls, "ns_timestamp_from_iso", "OO", input, utc) : nullptr;
        }
    }
    PyObject* microseconds = PyObject_CallMethod(cls, "_parse_iso_to_us_ts", "OO", input, utc);
    if (microseconds == nullptr) {
        return nullptr;
    }
    PyObject* result = multiply_units(microseconds, 1000);
    Py_DECREF(microseconds);
    return result;
}

template <int digits>
PyObject* round_seconds(PyObject* cls, PyObject* seconds, PyObject* round) {
    if (seconds == nullptr) {
        return nullptr;
    }
    if (digits != 0) {
        PyObject* scaled = multiply_by_class_units(cls, seconds);
        Py_DECREF(seconds);
        seconds = scaled;
        if (seconds == nullptr) {
            return nullptr;
        }
    }
    PyObject* result = PyObject_CallOneArg(round, seconds);
    Py_DECREF(seconds);
    return result;
}

template <int digits>
PyObject* parse_constructor_seconds(PyObject* cls, PyObject* input, PyObject* utc, PyObject* round) {
    const char* precision = digits == 0 ? "s" : digits == 3 ? "ms" : "us";
    PyObject* seconds = PyObject_CallMethod(cls, "_parse_to_float", "OsO", input, precision, utc);
    return round_seconds<digits>(cls, seconds, round);
}

template <int digits>
PyObject* resolve_number(PyTypeObject* type, PyObject* input, PyObject* utc, PyObject* config) {
    PyObject* cls = reinterpret_cast<PyObject*>(type);
    PyObject* round = PyTuple_GET_ITEM(config, round_number);
    int matches = PyObject_IsInstance(input, PyTuple_GET_ITEM(config, float_timestamp_type));
    if (matches != 0) {
        if (matches < 0) {
            return nullptr;
        }
        if (digits == 9) {
            return PyObject_CallMethod(input, "as_nsec", nullptr);
        }
        return round_seconds<digits>(cls, PyObject_CallMethod(input, "timestamp", nullptr), round);
    }
    if (digits >= 6) {
        matches = PyObject_IsInstance(input, PyTuple_GET_ITEM(config, integral_type));
        if (matches != 0) {
            return matches > 0 ? Py_NewRef(input) : nullptr;
        }
    }
    if (digits != 0) {
        matches = PyObject_IsInstance(input, PyTuple_GET_ITEM(config, number_type));
        if (matches != 0) {
            return matches > 0 ? PyObject_CallOneArg(round, input) : nullptr;
        }
    }
    if (digits == 9) {
        matches = PyObject_IsInstance(input, reinterpret_cast<PyObject*>(&PyUnicode_Type));
        return matches < 0 ? nullptr : resolve_constructor_text(cls, input, utc, matches > 0);
    }
    if (digits != 6) {
        return parse_constructor_seconds<digits>(cls, input, utc, round);
    }
    PyObject* microseconds = PyObject_CallMethod(cls, "_parse_iso_to_us_ts", "OO", input, utc);
    if (microseconds != nullptr || !PyErr_ExceptionMatches(PyExc_ValueError)) {
        return microseconds;
    }
    // Preserve the original ValueError as the exception context if fallback parsing fails.
    PyObject* error = PyErr_GetRaisedException();
    PyObject* handled = PyErr_GetHandledException();
    PyErr_SetHandledException(error);
    Py_DECREF(error);
    PyObject* number = parse_constructor_seconds<digits>(cls, input, utc, round);
    PyErr_SetHandledException(handled);
    Py_XDECREF(handled);
    return number;
}

template <int digits>
PyObject* resolve_timestamp(PyTypeObject* type, PyObject* input, PyObject* utc) {
    PyObject* config = conversion_config();
    if (config == nullptr) {
        return nullptr;
    }
    PyObject* resolved = resolve_number<digits>(type, input, utc, config);
    Py_DECREF(config);
    if (resolved == nullptr) {
        return nullptr;
    }
    PyObject* timestamp = Py_TYPE(resolved) == type ? Py_NewRef(resolved) : allocate_timestamp(type, resolved);
    Py_DECREF(resolved);
    return timestamp;
}

bool validate_native_timestamp_type(PyTypeObject* type) {
    // The four integer timestamp bases are the only types created by this module.
#ifdef PYPY_VERSION
    const long units = timestamp_units(type);
    if (units > 0) {
        return true;
    }
#else
    if (PyType_IsSubtype(type, &PyLong_Type) && PyType_GetModuleByDef(type, &module) != nullptr) {
        return true;
    }
#endif
    if (!PyErr_Occurred() || PyErr_ExceptionMatches(PyExc_TypeError)) {
        PyErr_SetString(PyExc_TypeError, "expected a native integer timestamp type");
    }
    return false;
}

template <int digits>
PyObject* from_iso(PyObject* cls, PyObject* const* args, Py_ssize_t nargs, PyObject* keywords) {
    if (nargs > 2) {
        PyErr_SetString(PyExc_TypeError, "from_iso() takes at most 2 positional arguments");
        return nullptr;
    }
    PyObject* text = nargs > 0 ? args[0] : nullptr;
    PyObject* utc = nargs > 1 ? args[1] : nullptr;
    if (keywords != nullptr) {
        for (Py_ssize_t i = 0; i < PyTuple_GET_SIZE(keywords); ++i) {
            PyObject* key = PyTuple_GET_ITEM(keywords, i);
            PyObject** destination;
            if (PyUnicode_CompareWithASCIIString(key, "ts") == 0) {
                destination = &text;
            } else if (PyUnicode_CompareWithASCIIString(key, "utc") == 0) {
                destination = &utc;
            } else {
                PyErr_Format(PyExc_TypeError, "from_iso() got an unexpected keyword argument '%U'", key);
                return nullptr;
            }
            if (*destination != nullptr) {
                PyErr_Format(PyExc_TypeError, "from_iso() got multiple values for argument '%U'", key);
                return nullptr;
            }
            *destination = args[nargs + i];
        }
    }
    if (text == nullptr || !PyUnicode_Check(text)) {
        PyErr_SetString(PyExc_TypeError, "from_iso() requires a timestamp string");
        return nullptr;
    }
    if (utc == nullptr) {
        utc = Py_True;
    }
    auto* type = reinterpret_cast<PyTypeObject*>(cls);
    PyObject* parsed = parse_timestamp_text<digits, true>(type, text, utc);
    if (parsed != Py_None) {
        return parsed;
    }
    Py_DECREF(parsed);
    const auto length = digits == 9 ? PyObject_Length(text) : 0;
    if (length < 0) {
        return nullptr;
    }
    PyObject* value = PyObject_CallMethod(cls, length <= 14 ? "timestamp_from_iso" : "ns_timestamp_from_iso", "OO", text, utc);
    if (value == nullptr) {
        return nullptr;
    }
    if (length <= 14) {
        PyObject* scaled = digits == 9 ? multiply_units(value, 1000000000) : multiply_by_class_units(cls, value);
        Py_DECREF(value);
        if (scaled == nullptr) {
            return nullptr;
        }
        PyObject* result = PyObject_CallOneArg(cls, scaled);
        Py_DECREF(scaled);
        return result;
    }
    PyObject* result = allocate_timestamp(type, value);
    Py_DECREF(value);
    return result;
}

template <int digits>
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
        const char* signature = digits == 0 ? "O|O:iTS" : digits == 3 ? "O|O:iTSms" : digits == 6 ? "O|O:iTSus" : "O|O:iTSns";
        if (!PyArg_ParseTupleAndKeywords(args, keywords, signature, const_cast<char**>(names), &input, &utc)) {
            return nullptr;
        }
    }

    if (PyLong_CheckExact(input) || (digits == 9 && PyBool_Check(input))) {
        if (keywords == nullptr && nargs == 1) {
            return allocate_int_subtype(type, args);
        }
        return allocate_timestamp(type, input);
    }
    if (Py_TYPE(input) == type) {
        return Py_NewRef(input);
    }
    if (PyFloat_CheckExact(input)) {
        return allocate_rounded_float(type, PyFloat_AS_DOUBLE(input));
    }
    if (digits == 9 ? PyUnicode_Check(input) : PyUnicode_CheckExact(input)) {
        PyObject* parsed = parse_timestamp_text<digits, false>(type, input, utc);
        if (parsed != Py_None) {
            return parsed;
        }
        Py_DECREF(parsed);
    }
    if (PyIndex_Check(input)) {
        // Timestamp unit classes have ABCMeta or a derived metaclass.
        const bool int_subclass = PyLong_Check(input) && Py_TYPE(Py_TYPE(input)) == &PyType_Type;
        const int numpy_scalar = PyLong_Check(input) ? 0 : is_numpy_int64(Py_TYPE(input));
        if (numpy_scalar < 0) {
            return nullptr;
        }
        if (numpy_scalar || int_subclass) {
            if (digits == 0) {
                // Seconds historically pass non-exact integers through float.
                const double number = PyFloat_AsDouble(input);
                return number == -1.0 && PyErr_Occurred() ? nullptr : allocate_rounded_float(type, number);
            }
            if (numpy_scalar || digits == 3) {
                PyObject* number;
                if (numpy_scalar) {
                    number = PyNumber_Index(input);
                } else {
                    PyObject* config = conversion_config();
                    if (config == nullptr) {
                        return nullptr;
                    }
                    number = PyObject_CallOneArg(PyTuple_GET_ITEM(config, round_number), input);
                    Py_DECREF(config);
                }
                if (number == nullptr) {
                    return nullptr;
                }
                PyObject* result = allocate_timestamp(type, number);
                Py_DECREF(number);
                return result;
            }
            if (keywords == nullptr && nargs == 1) {
                return allocate_int_subtype(type, args);
            }
            return allocate_timestamp(type, input);
        }
        if (PyLong_Check(input)) {
            const long source_units = timestamp_units(Py_TYPE(input));
            if (source_units < 0) {
                return nullptr;
            }
            if (source_units != 0) {
                return convert_integer_units(type, input, source_units, units_per_second[digits / 3]);
            }
        }
    }
    return resolve_timestamp<digits>(type, input, utc);
}

PyObject* try_parse_ns(PyObject*, PyObject* const* args, Py_ssize_t nargs) {
    if (nargs != 2) {
        PyErr_SetString(PyExc_TypeError, "nanosecond parser requires text and utc");
        return nullptr;
    }
    return parse_nanoseconds(args[0], args[1]);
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
    if (!validate_native_timestamp_type(type)) {
        return nullptr;
    }
    return allocate_timestamp(type, value);
}

PyObject* from_int64_scalar(PyObject*, PyObject* const* args, Py_ssize_t nargs) {
    if (nargs != 2 || !PyType_Check(args[0])) {
        PyErr_SetString(PyExc_TypeError, "int64 conversion requires a timestamp type and a scalar");
        return nullptr;
    }
    auto* type = reinterpret_cast<PyTypeObject*>(args[0]);
    if (!validate_native_timestamp_type(type)) {
        return nullptr;
    }
    const int numpy_scalar = is_numpy_int64(Py_TYPE(args[1]));
    if (numpy_scalar < 0) {
        return nullptr;
    }
    if (!numpy_scalar) {
        Py_RETURN_NONE;
    }
    PyObject* number = PyNumber_Index(args[1]);
    if (number == nullptr) {
        return nullptr;
    }
    PyObject* result = allocate_timestamp(type, number);
    Py_DECREF(number);
    return result;
}

PyObject* from_int64_buffer(PyObject*, PyObject* const* args, Py_ssize_t nargs) {
    if (nargs != 2 || !PyType_Check(args[0])) {
        PyErr_SetString(PyExc_TypeError, "int64 conversion requires a timestamp type and a buffer");
        return nullptr;
    }
    auto* type = reinterpret_cast<PyTypeObject*>(args[0]);
    if (!validate_native_timestamp_type(type)) {
        return nullptr;
    }

    Py_buffer view;
    if (PyObject_GetBuffer(args[1], &view, PyBUF_CONTIG_RO) < 0) {
        return nullptr;
    }
    constexpr Py_ssize_t item_size = sizeof(std::int64_t);
    if (view.ndim != 1 || view.itemsize != item_size || view.len % item_size != 0) {
        PyBuffer_Release(&view);
        PyErr_SetString(PyExc_TypeError, "expected a one-dimensional contiguous int64 buffer");
        return nullptr;
    }

    const auto* data = static_cast<const char*>(view.buf);
    const Py_ssize_t size = view.len / item_size;
    PyObject* result = PyList_New(size);
    if (result != nullptr) {
        for (Py_ssize_t i = 0; i < size; ++i) {
            // Contiguous buffers can still be unaligned.
            std::int64_t value;
            std::memcpy(&value, data + i * item_size, item_size);
            PyObject* number = PyLong_FromLongLong(value);
            PyObject* timestamp = number == nullptr ? nullptr : allocate_timestamp(type, number);
            Py_XDECREF(number);
            if (timestamp == nullptr) {
                Py_CLEAR(result);
                break;
            }
            PyList_SET_ITEM(result, i, timestamp);
        }
    }
    PyBuffer_Release(&view);
    return result;
}

PyObject* pack_int64(PyObject*, PyObject* values) {
    // Take a snapshot before reading items from a potentially mutable iterable.
    PyObject* items = PySequence_Tuple(values);
    if (items == nullptr) {
        return nullptr;
    }
    constexpr Py_ssize_t item_size = sizeof(std::int64_t);
    const Py_ssize_t size = PyTuple_GET_SIZE(items);
    if (size > PY_SSIZE_T_MAX / item_size) {
        Py_DECREF(items);
        return PyErr_NoMemory();
    }
    PyObject* result = PyByteArray_FromStringAndSize(nullptr, size * item_size);
    if (result != nullptr) {
        char* data = PyByteArray_AS_STRING(result);
        for (Py_ssize_t i = 0; i < size; ++i) {
            const long long value = PyLong_AsLongLong(PyTuple_GET_ITEM(items, i));
            if (value == -1 && PyErr_Occurred()) {
                Py_CLEAR(result);
                break;
            }
            if (value < INT64_MIN || value > INT64_MAX) {
                PyErr_SetString(PyExc_OverflowError, "value is outside the int64 range");
                Py_CLEAR(result);
                break;
            }
            const auto payload = static_cast<std::int64_t>(value);
            std::memcpy(data + i * item_size, &payload, item_size);
        }
    }
    Py_DECREF(items);
    return result;
}

int initialize_module(PyObject* extension) {
    if (add_constructor_type<0>(extension, "_TimestampConstructorS", "tsx._timestamp_native._TimestampConstructorS") < 0
        || add_constructor_type<3>(extension, "_TimestampConstructorMs", "tsx._timestamp_native._TimestampConstructorMs") < 0
        || add_constructor_type<6>(extension, "_TimestampConstructorUs", "tsx._timestamp_native._TimestampConstructorUs") < 0
        || add_constructor_type<9>(extension, "_TimestampConstructor", "tsx._timestamp_native._TimestampConstructor") < 0) {
        return -1;
    }
    numpy_types_generation.fetch_add(1, std::memory_order_release);
    return 0;
}

PyMethodDef methods[] = {
    {"_configure_conversion", configure_conversion, METH_O, nullptr},
    {"_try_parse_ns", reinterpret_cast<PyCFunction>(try_parse_ns), METH_FASTCALL, nullptr},
    {"_reconstruct_timestamp", reconstruct_timestamp, METH_VARARGS, nullptr},
    {"_from_int64_buffer", reinterpret_cast<PyCFunction>(from_int64_buffer), METH_FASTCALL, nullptr},
    {"_from_int64_scalar", reinterpret_cast<PyCFunction>(from_int64_scalar), METH_FASTCALL, nullptr},
    {"_pack_int64", pack_int64, METH_O, nullptr},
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
