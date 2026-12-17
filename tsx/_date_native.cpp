#define PY_SSIZE_T_CLEAN
#include <Python.h>
#include <atomic>
#include <new>
#ifndef TSX_PORTABLE_PYTHON
#include <datetime.h>
#endif

#include "_iso_format.h"

namespace {

// Short codes fit in eight ASCII bytes. Keep the 450-zone table below half full.
constexpr unsigned index_bits = 10;
constexpr size_t capacity = 1U << index_bits;

extern PyModuleDef module;

struct Zoned {
    PyObject_HEAD
    tsx::CivilDate date;
    unsigned index;
};

struct Code {
    std::uint64_t key;
    PyObject* zone;
    PyObject* name;
    // 0 means uninitialized, -1 no omissions, -2 use ZoneInfo, otherwise YYYYMMDD.
    std::atomic<int> skipped;
};

struct ZoneName {
    PyObject* name;
    const char* text;
    Py_ssize_t length;
    Code* code;
};

struct State {
    PyObject* date;
    PyObject* datetime;
    PyObject* timedelta;
    PyObject* tz;
    PyObject* resolve_tz;
    Code codes[capacity];
    PyObject* storage;
    PyObject* naive;
    ZoneName names[capacity * 2];
    PyObject* load_skips;
#ifndef TSX_PORTABLE_PYTHON
    PyDateTime_CAPI* api;
#endif
};

State* state(PyObject* module) {
    return static_cast<State*>(PyModule_GetState(module));
}

int traverse(PyObject* module, visitproc visit, void* arg) {
    State* s = state(module);
    Py_VISIT(s->date);
    Py_VISIT(s->datetime);
    Py_VISIT(s->timedelta);
    Py_VISIT(s->tz);
    Py_VISIT(s->resolve_tz);
    for (auto& code : s->codes) {
        Py_VISIT(code.zone);
        Py_VISIT(code.name);
    }
    Py_VISIT(s->storage);
    Py_VISIT(s->naive);
    for (auto& entry : s->names) Py_VISIT(entry.name);
    Py_VISIT(s->load_skips);
    return 0;
}

int clear(PyObject* module) {
    State* s = state(module);
    Py_CLEAR(s->date);
    Py_CLEAR(s->datetime);
    Py_CLEAR(s->timedelta);
    Py_CLEAR(s->tz);
    Py_CLEAR(s->resolve_tz);
    for (auto& code : s->codes) {
        Py_CLEAR(code.zone);
        Py_CLEAR(code.name);
    }
    Py_CLEAR(s->storage);
    Py_CLEAR(s->naive);
    for (auto& entry : s->names) Py_CLEAR(entry.name);
    Py_CLEAR(s->load_skips);
    return 0;
}

Code* code_slot(State* s, const char* text, Py_ssize_t length, bool insert = false) {
    if (length < 1 || length > 8) return nullptr;
    std::uint64_t key = 0;
    for (Py_ssize_t i = 0; i < length; ++i) {
        auto ch = static_cast<unsigned char>(text[i]);
        if (!ch || ch > 127) return nullptr;
        key = (key << 8) | ch;
    }
    // Multiplicative hashing spreads codes with common suffixes across the table.
    size_t index = (key * 0x9e3779b97f4a7c15ULL) >> (64 - index_bits);
    for (size_t probes = 0; probes < capacity; ++probes) {
        Code& slot = s->codes[index];
        if (slot.key == key) return &slot;
        if (!slot.zone) {
            if (insert) slot.key = key;
            return &slot;
        }
        index = (index + 1) % capacity;
    }
    return nullptr;
}

// Match the input slice directly, without allocating a temporary Python string.
ZoneName* find_name(State* s, const char* text, Py_ssize_t length) {
    constexpr size_t count = capacity * 2;
    if (length < 1) return nullptr;
    size_t index = (length * 131 + text[0] * 31 + text[length / 2] * 17 + text[length - 1]) % count;
    for (size_t probes = 0; probes < count; ++probes) {
        ZoneName& entry = s->names[index];
        if (!entry.name || (length == entry.length && !std::memcmp(text, entry.text, length))) return &entry;
        index = (index + 1) % count;
    }
    return nullptr;
}

int register_name(State* s, PyObject* name, Code* code) {
    Py_ssize_t length;
    const char* text = PyUnicode_AsUTF8AndSize(name, &length);
    if (!text) return -1;
    ZoneName* entry = find_name(s, text, length);
    if (!entry || entry->name) {
        PyErr_Format(PyExc_ValueError, "duplicate or invalid zone name %R", name);
        return -1;
    }
    *entry = {Py_NewRef(name), text, length, code};
    return 0;
}

int register_zone(State* s, PyObject* zone) {
    PyObject* code = PyObject_GetAttrString(zone, "value");
    if (!code) return -1;
    Py_ssize_t length;
    const char* text = PyUnicode_AsUTF8AndSize(code, &length);
    Code* slot = text ? code_slot(s, text, length, true) : nullptr;
    if (!slot || slot->zone) {
        if (text) PyErr_Format(PyExc_ValueError, "invalid or duplicate timezone code %R", code);
        Py_DECREF(code);
        return -1;
    }
    slot->zone = Py_NewRef(zone);
    Py_DECREF(code);

    PyObject* name = PyObject_GetAttrString(zone, "iana_name");
    if (!name) return -1;
    int status = register_name(s, name, slot);
    slot->name = name;
    if (status < 0) return -1;

    PyObject* aliases = PyObject_GetAttrString(zone, "aliases");
    if (!aliases) return -1;
    PyObject* iter = PyObject_GetIter(aliases);
    Py_DECREF(aliases);
    if (!iter) return -1;
    while (PyObject* alias = PyIter_Next(iter)) {
        status = register_name(s, alias, slot);
        Py_DECREF(alias);
        if (status < 0) break;
    }
    Py_DECREF(iter);
    return PyErr_Occurred() ? -1 : status;
}

int initialize(PyObject* module) {
    State* s = state(module);
    for (auto& code : s->codes) new (&code.skipped) std::atomic<int>(0);
    PyObject* dt = PyImport_ImportModule("datetime");
    if (!dt) return -1;
    s->date = PyObject_GetAttrString(dt, "date");
    s->datetime = PyObject_GetAttrString(dt, "datetime");
    s->timedelta = PyObject_GetAttrString(dt, "timedelta");
    Py_DECREF(dt);
    if (!s->date || !s->datetime || !s->timedelta) return -1;
#ifndef TSX_PORTABLE_PYTHON
    s->api = static_cast<PyDateTime_CAPI*>(PyCapsule_Import(PyDateTime_CAPSULE_NAME, 0));
    if (!s->api) return -1;
#endif
    PyObject* skipped = PyImport_ImportModule("tsx._skipped");
    if (!skipped) return -1;
    s->load_skips = PyObject_GetAttrString(skipped, "load_skipped_days");
    Py_DECREF(skipped);
    if (!s->load_skips) return -1;
    PyObject* tz = PyImport_ImportModule("tsx.tz");
    if (!tz) return -1;
    s->tz = PyObject_GetAttrString(tz, "TZ");
    s->resolve_tz = PyObject_GetAttrString(tz, "_resolve_tz");
    Py_DECREF(tz);
    if (!s->tz || !s->resolve_tz) return -1;
    PyObject* iter = PyObject_GetIter(s->tz);
    if (!iter) return -1;
    while (PyObject* zone = PyIter_Next(iter)) {
        int status = register_zone(s, zone);
        Py_DECREF(zone);
        if (status < 0) break;
    }
    Py_DECREF(iter);
    return PyErr_Occurred() ? -1 : 0;
}

// Tables are private and immutable once module initialization finishes.
PyObject* tz_from_code(PyObject* module, PyObject* code) {
    if (!PyUnicode_Check(code)) return PyErr_Format(PyExc_TypeError, "expected a timezone string");
    Py_ssize_t length;
    const char* data = PyUnicode_AsUTF8AndSize(code, &length);
    if (!data) return nullptr;
    Code* slot = code_slot(state(module), data, length);
    if (!slot || !slot->zone) return PyErr_Format(PyExc_ValueError, "unknown timezone code %R", code);
    return Py_NewRef(slot->zone);
}

bool parse(State* s, PyObject* text, const char* mode, tsx::CivilDate& date, Code*& zone) {
    Py_ssize_t length;
    const char* data = PyUnicode_AsUTF8AndSize(text, &length);
    if (!data) return false;
    bool extended = length >= 10 && data[4] == '-' && data[7] == '-';
    if (length < 8 || (std::strcmp(mode, "auto") != 0 && (extended || std::strcmp(mode, "compact") != 0))
        || (extended && length != 10 && (length < 13 || data[10] != '[' || data[length - 1] != ']'))) {
        PyErr_Format(PyExc_ValueError, "invalid date format %R", text);
        return false;
    }
    int century = tsx::read_pair(data);
    int year = tsx::read_pair(data + 2);
    date = {century * 100 + year, tsx::read_pair(data + (extended ? 5 : 4)), tsx::read_pair(data + (extended ? 8 : 6))};
    if (century < 0 || year < 0 || date.month < 0 || date.day < 0) {
        PyErr_Format(PyExc_ValueError, "invalid date %R", text);
        return false;
    }
    if (!extended && length > 8) {
        Code* slot = code_slot(s, data + 8, length - 8);
        zone = slot && slot->zone ? slot : nullptr;
    } else if (extended && length > 10) {
        ZoneName* entry = find_name(s, data + 11, length - 12);
        zone = entry ? entry->code : nullptr;
    }
    if (!zone && length != (extended ? 10 : 8)) {
        if (!PyErr_Occurred()) PyErr_Format(PyExc_ValueError, "unknown timezone in date %R", text);
        return false;
    }
    return true;
}

bool is_type(PyObject* cls, PyObject* base) {
    return PyType_Check(cls) && PyType_Check(base)
        && PyType_IsSubtype(reinterpret_cast<PyTypeObject*>(cls), reinterpret_cast<PyTypeObject*>(base));
}

PyObject* make_date(State* s, PyObject* cls, tsx::CivilDate date) {
    if (!is_type(cls, s->date) || is_type(cls, s->datetime)) {
        return PyErr_Format(PyExc_TypeError, "expected a date class");
    }
#ifdef TSX_PORTABLE_PYTHON
    return PyObject_CallMethod(s->date, "__new__", "Oiii", cls, date.year, date.month, date.day);
#else
    return s->api->Date_FromDate(date.year, date.month, date.day, reinterpret_cast<PyTypeObject*>(cls));
#endif
}

PyObject* clear_skipped_days(PyObject* module, PyObject*) {
    for (auto& code : state(module)->codes) code.skipped.store(0, std::memory_order_relaxed);
    Py_RETURN_NONE;
}

PyObject* zoned_date(State* s, PyTypeObject* cls, tsx::CivilDate date, Code* code) {
    constexpr int lengths[] = {31, 28, 31, 30, 31, 30, 31, 31, 30, 31, 30, 31};
    if (date.year < 1 || date.month < 1 || date.month > 12 || date.day < 1
        || date.day > lengths[date.month - 1] + (date.month == 2 && tsx::is_leap(date.year))) {
        return PyErr_Format(PyExc_ValueError, "date component out of range");
    }
    int skipped = code->skipped.load(std::memory_order_relaxed);
    if (skipped == 0) {
        PyObject* days = PyObject_CallOneArg(s->load_skips, code->name);
        if (!days) return nullptr;
        skipped = -2;
        if (PyTuple_Check(days)) {
            if (PyTuple_GET_SIZE(days) == 0) skipped = -1;
            if (PyTuple_GET_SIZE(days) == 1) skipped = static_cast<int>(PyLong_AsLong(PyTuple_GET_ITEM(days, 0)));
        }
        Py_DECREF(days);
        if (PyErr_Occurred()) return nullptr;
        code->skipped.store(skipped, std::memory_order_relaxed);
    }
    if (skipped == -2 || skipped == date.year * 10000 + date.month * 100 + date.day) {
        PyObject* day = make_date(s, s->naive, date);
        if (!day) return nullptr;
        PyObject* result = PyObject_CallMethod(reinterpret_cast<PyObject*>(cls), "_validate_day", "OO", day, code->zone);
        Py_DECREF(day);
        if (!result) return nullptr;
        Py_DECREF(result);
    }
    auto* value = reinterpret_cast<Zoned*>(cls->tp_alloc(cls, 0));
    if (!value) return nullptr;
    value->date = date;
    value->index = static_cast<unsigned>(code - s->codes);
    return reinterpret_cast<PyObject*>(value);
}

PyObject* build_date(State* s, PyObject* const* args, Py_ssize_t n) {
    if (n != 7 && n != 8) return PyErr_Format(PyExc_TypeError, "expected seven or eight arguments");
    PyObject *cls = args[0], *naive = args[1], *zoned = args[2], *year = args[3], *month = args[4], *day = args[5], *tz = args[6];
    const char* mode = n == 8 ? PyUnicode_AsUTF8(args[7]) : "auto";
    if (!mode) return nullptr;
    Code* zone = nullptr;
    tsx::CivilDate date;
    if (PyUnicode_Check(year)) {
        if (month != Py_None || day != Py_None || tz != Py_None) {
            return PyErr_Format(PyExc_TypeError, "a date string must be the only argument");
        }
        if (!parse(s, year, mode, date, zone)) return nullptr;
    } else {
        if (std::strcmp(mode, "auto") != 0 || month == Py_None || day == Py_None) {
            return PyErr_Format(PyExc_TypeError, "expected a date string or year, month and day");
        }
        int* fields[] = {&date.year, &date.month, &date.day};
        for (int i = 0; i < 3; ++i) {
            PyObject* value = args[i + 3];
            long n = PyLong_AsLong(value);
            if (n == -1 && PyErr_Occurred()) return nullptr;
            if (n < 1 || n > 9999) return PyErr_Format(PyExc_ValueError, "date component out of range");
            *fields[i] = static_cast<int>(n);
        }
        if (tz != Py_None && !Py_IS_TYPE(tz, reinterpret_cast<PyTypeObject*>(s->tz))) {
            return PyErr_Format(PyExc_TypeError, "tz must be a TZ member");
        }
        if (tz != Py_None) {
            Py_ssize_t length;
            const char* text = PyUnicode_AsUTF8AndSize(tz, &length);
            if (!text) return nullptr;
            zone = code_slot(s, text, length);
            if (!zone || zone->zone != tz) return PyErr_Format(PyExc_ValueError, "unknown timezone");
        }
    }
    bool wants_naive = is_type(cls, naive);
    bool wants_zone = is_type(cls, zoned);
    if (!zone) {
        if (wants_zone) return PyErr_Format(PyExc_TypeError, "TZDate requires a timezone");
        return make_date(s, wants_naive ? cls : naive, date);
    }
    if (wants_naive) return PyErr_Format(PyExc_TypeError, "NaiveDate cannot have a timezone");
    PyObject* target = wants_zone ? cls : zoned;
    if (!s->storage || !is_type(target, s->storage)) return PyErr_Format(PyExc_TypeError, "expected a TZDate class");
    return zoned_date(s, reinterpret_cast<PyTypeObject*>(target), date, zone);
}

PyObject* new_date(PyObject* module, PyObject* const* args, Py_ssize_t n) {
    return build_date(state(module), args, n);
}

State* zoned_state(PyTypeObject* cls) {
    PyObject* owner = PyType_GetModule(cls);
    if (owner && PyModule_GetDef(owner) == &module) return state(owner);
    PyErr_Clear();
    owner = PyType_GetModuleByDef(cls, &module);
    return owner ? state(owner) : nullptr;
}

PyObject* construct_zoned(PyTypeObject* cls, PyObject* args, PyObject* kwargs) {
    State* s = zoned_state(cls);
    if (!s || !s->naive) return PyErr_Format(PyExc_TypeError, "date types are not initialized");
    if (PyTuple_GET_SIZE(args) == 1 && !kwargs && PyUnicode_Check(PyTuple_GET_ITEM(args, 0))) {
        tsx::CivilDate date;
        Code* zone = nullptr;
        if (!parse(s, PyTuple_GET_ITEM(args, 0), "auto", date, zone)) return nullptr;
        if (!zone) return PyErr_Format(PyExc_TypeError, "TZDate requires a timezone");
        return zoned_date(s, cls, date, zone);
    }
    PyObject* year;
    PyObject *month = Py_None, *day = Py_None, *tz = Py_None;
    static const char* names[] = {"year", "month", "day", "tz", nullptr};
    if (!PyArg_ParseTupleAndKeywords(args, kwargs, "O|OOO:TZDate", const_cast<char**>(names), &year, &month, &day, &tz)) return nullptr;
    PyObject* resolved = nullptr;
    if (tz != Py_None && !Py_IS_TYPE(tz, reinterpret_cast<PyTypeObject*>(s->tz))) {
        resolved = PyObject_CallOneArg(s->resolve_tz, tz);
        if (!resolved) return nullptr;
        tz = resolved;
    }
    PyObject* fields[] = {reinterpret_cast<PyObject*>(cls), s->naive, s->storage, year, month, day, tz};
    PyObject* result = build_date(s, fields, 7);
    Py_XDECREF(resolved);
    return result;
}

template <int tsx::CivilDate::*field>
PyObject* get_field(Zoned* self, void*) {
    return PyLong_FromLong(self->date.*field);
}

PyObject* get_date(Zoned* self, void*) {
    State* s = zoned_state(Py_TYPE(self));
    return s ? make_date(s, s->naive, self->date) : nullptr;
}

PyObject* get_tz(Zoned* self, void*) {
    State* s = zoned_state(Py_TYPE(self));
    return s ? Py_NewRef(s->codes[self->index].zone) : nullptr;
}

PyObject* bind_naive(PyObject* module, PyObject* cls) {
    State* s = state(module);
    if (s->naive || !is_type(cls, s->date) || is_type(cls, s->datetime)) return PyErr_Format(PyExc_TypeError, "expected NaiveDate");
    s->naive = Py_NewRef(cls);
    Py_RETURN_NONE;
}

template <bool extended>
void write_date(char* out, tsx::CivilDate date) {
    tsx::write_pair(out, date.year / 100);
    tsx::write_pair(out, date.year % 100);
    if (extended) *out++ = '-';
    tsx::write_pair(out, date.month);
    if (extended) *out++ = '-';
    tsx::write_pair(out, date.day);
}

template <bool extended>
PyObject* format_zoned(PyObject* obj, PyObject*) {
    auto* self = reinterpret_cast<Zoned*>(obj);
    State* s = zoned_state(Py_TYPE(self));
    if (!s) return nullptr;
    Code& code = s->codes[self->index];
    Py_ssize_t length;
    const char* suffix = PyUnicode_AsUTF8AndSize(extended ? code.name : code.zone, &length);
    if (!suffix) return nullptr;
    constexpr int prefix = extended ? 11 : 8;
    PyObject* result = PyUnicode_New(prefix + length + extended, 127);
    if (!result) return nullptr;
    char* out = reinterpret_cast<char*>(PyUnicode_1BYTE_DATA(result));
    write_date<extended>(out, self->date);
    if (extended) out[10] = '[';
    std::memcpy(out + prefix, suffix, length);
    if (extended) out[prefix + length] = ']';
    return result;
}

PyObject* display_zoned(PyObject* obj) {
    return format_zoned<true>(obj, nullptr);
}

PyObject* create_storage(PyObject* module, PyObject* base) {
    State* s = state(module);
    if (!s->naive || s->storage || !PyType_Check(base)) return PyErr_Format(PyExc_TypeError, "expected date base");
    static PyGetSetDef fields[] = {
        {"year", reinterpret_cast<getter>(get_field<&tsx::CivilDate::year>), nullptr, nullptr, nullptr},
        {"month", reinterpret_cast<getter>(get_field<&tsx::CivilDate::month>), nullptr, nullptr, nullptr},
        {"day", reinterpret_cast<getter>(get_field<&tsx::CivilDate::day>), nullptr, nullptr, nullptr},
        {"_date", reinterpret_cast<getter>(get_date), nullptr, nullptr, nullptr},
        {"_tz", reinterpret_cast<getter>(get_tz), nullptr, nullptr, nullptr},
        {nullptr, nullptr, nullptr, nullptr, nullptr},
    };
    static PyMethodDef methods[] = {
        {"compact", format_zoned<false>, METH_NOARGS, "Return YYYYMMDD followed by the short zone code."},
        {nullptr, nullptr, 0, nullptr},
    };
    PyObject* doc = PyObject_GetAttrString(base, "__doc__");
    if (!doc) return nullptr;
    PyObject* signature = PyUnicode_FromFormat("TZDate(year, month=None, day=None, tz=None)\n--\n\n%S", doc);
    Py_DECREF(doc);
    if (!signature) return nullptr;
    const char* text = PyUnicode_AsUTF8(signature);
    if (!text) {
        Py_DECREF(signature);
        return nullptr;
    }
    PyType_Slot slots[] = {
        {Py_tp_doc, const_cast<char*>(text)},
        {Py_tp_methods, methods},
        {Py_tp_str, reinterpret_cast<void*>(display_zoned)},
        {Py_tp_new, reinterpret_cast<void*>(construct_zoned)},
        {Py_tp_getset, fields},
        {0, nullptr},
    };
    PyType_Spec spec = {"tsx.dates.TZDate", sizeof(Zoned), 0, Py_TPFLAGS_DEFAULT | Py_TPFLAGS_BASETYPE, slots};
    PyObject* bases = PyTuple_Pack(1, base);
    if (bases) {
        s->storage = PyType_FromModuleAndSpec(module, &spec, bases);
        Py_DECREF(bases);
    }
    Py_DECREF(signature);
    return Py_XNewRef(s->storage);
}

bool read_date(State* s, PyObject* obj, tsx::CivilDate& date) {
    auto* cls = reinterpret_cast<PyObject*>(Py_TYPE(obj));
    if (!is_type(cls, s->date) || is_type(cls, s->datetime)) {
        PyErr_SetString(PyExc_TypeError, "expected a date");
        return false;
    }
#ifdef TSX_PORTABLE_PYTHON
    PyObject* ordinal = PyObject_CallMethod(s->date, "toordinal", "O", obj);
    if (!ordinal) return false;
    long days = PyLong_AsLong(ordinal);
    Py_DECREF(ordinal);
    if (days == -1 && PyErr_Occurred()) return false;
    date = tsx::civil_date(static_cast<int>(days) - 719163);
#else
    date = {PyDateTime_GET_YEAR(obj), PyDateTime_GET_MONTH(obj), PyDateTime_GET_DAY(obj)};
#endif
    return true;
}

PyObject* format_compact(PyObject* module, PyObject* day) {
    tsx::CivilDate date;
    State* s = state(module);
    if (s->storage && PyObject_TypeCheck(day, reinterpret_cast<PyTypeObject*>(s->storage))) return format_zoned<false>(day, nullptr);
    if (!read_date(s, day, date)) return nullptr;
    char buffer[8];
    write_date<false>(buffer, date);
    return PyUnicode_FromStringAndSize(buffer, 8);
}

int ordinal(tsx::CivilDate date) {
    constexpr int before_month[] = {0, 31, 59, 90, 120, 151, 181, 212, 243, 273, 304, 334};
    return tsx::days_before_year(date.year) + before_month[date.month - 1]
        + (date.month > 2 && tsx::is_leap(date.year)) + date.day;
}

PyObject* add_days(PyObject* module, PyObject* const* args, Py_ssize_t n) {
    if (n != 2) return PyErr_Format(PyExc_TypeError, "expected date and days");
    State* s = state(module);
    tsx::CivilDate date;
    if (!read_date(s, args[0], date)) return nullptr;
    if (PyBool_Check(args[1])) return PyErr_Format(PyExc_TypeError, "expected an integer day count");
    long days = PyLong_AsLong(args[1]);
    if (days == -1 && PyErr_Occurred()) return nullptr;
    int start = ordinal(date);
    if (days < 1 - start || days > tsx::days_before_year(10000) - start) {
        return PyErr_Format(PyExc_OverflowError, "date value out of range");
    }
    return make_date(s, reinterpret_cast<PyObject*>(Py_TYPE(args[0])), tsx::civil_date(start + static_cast<int>(days) - 719163));
}

enum class Operation { equal, compare, subtract };

template <Operation op>
PyObject* difference(PyObject* module, PyObject* const* args, Py_ssize_t n) {
    if (n != 4) return PyErr_Format(PyExc_TypeError, "expected two date and timezone pairs");
    if (args[1] != args[3]) {
        if (op == Operation::equal) Py_RETURN_FALSE;
        return PyErr_Format(PyExc_TypeError, "dates must have the same timezone");
    }
    State* s = state(module);
    tsx::CivilDate a, b;
    if (!read_date(s, args[0], a) || !read_date(s, args[2], b)) return nullptr;
    int days = ordinal(a) - ordinal(b);
    if (op == Operation::equal) return PyBool_FromLong(days == 0);
    if (op == Operation::compare) return PyLong_FromLong((days > 0) - (days < 0));
#ifdef TSX_PORTABLE_PYTHON
    return PyObject_CallFunction(s->timedelta, "i", days);
#else
    return s->api->Delta_FromDelta(days, 0, 0, 0, s->api->DeltaType);
#endif
}

PyObject* hash_date(PyObject* module, PyObject* const* args, Py_ssize_t n) {
    if (n != 2) return PyErr_Format(PyExc_TypeError, "expected date and timezone");
    State* s = state(module);
    if (args[1] == Py_None) return PyObject_CallMethod(s->date, "__hash__", "O", args[0]);
    PyObject* pair = PyTuple_Pack(2, args[0], args[1]);
    if (!pair) return nullptr;
    Py_hash_t hash = PyObject_Hash(pair);
    Py_DECREF(pair);
    return hash == -1 ? nullptr : PyLong_FromSsize_t(hash);
}

PyMethodDef methods[] = {
    {"clear_skipped_days", clear_skipped_days, METH_NOARGS, nullptr},
    {"create_storage", create_storage, METH_O, nullptr},
    {"bind_naive", bind_naive, METH_O, nullptr},
    {"new_date", reinterpret_cast<PyCFunction>(new_date), METH_FASTCALL, nullptr},
    {"tz_from_code", tz_from_code, METH_O, nullptr},
    {"format_compact", format_compact, METH_O, nullptr},
    {"add_days", reinterpret_cast<PyCFunction>(add_days), METH_FASTCALL, nullptr},
    {"subtract_dates", reinterpret_cast<PyCFunction>(difference<Operation::subtract>), METH_FASTCALL, nullptr},
    {"compare_date", reinterpret_cast<PyCFunction>(difference<Operation::compare>), METH_FASTCALL, nullptr},
    {"equal_date", reinterpret_cast<PyCFunction>(difference<Operation::equal>), METH_FASTCALL, nullptr},
    {"hash_date", reinterpret_cast<PyCFunction>(hash_date), METH_FASTCALL, nullptr},
    {nullptr, nullptr, 0, nullptr},
};

PyModuleDef_Slot slots[] = {
    {Py_mod_exec, reinterpret_cast<void*>(initialize)},
#if PY_VERSION_HEX >= 0x030D0000
    {Py_mod_gil, Py_MOD_GIL_NOT_USED},
#endif
    {0, nullptr},
};

PyModuleDef module = {
    PyModuleDef_HEAD_INIT, "_date_native", nullptr, sizeof(State), methods, slots, traverse, clear, nullptr,
};

}  // namespace

PyMODINIT_FUNC PyInit__date_native() {
    return PyModuleDef_Init(&module);
}
