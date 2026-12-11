#ifndef TSX_ISO_PYTHON_H
#define TSX_ISO_PYTHON_H

#include <Python.h>

#include "_iso_parser.h"

namespace tsx {

inline int parse_python_instant(PyObject* text, IsoInstant& instant) {
    // Keep coercions, Unicode, and string subclasses on the Python compatibility path.
    if (!PyUnicode_CheckExact(text) || !PyUnicode_IS_ASCII(text)) {
        return 0;
    }

    Py_ssize_t length;
    const char* buffer = PyUnicode_AsUTF8AndSize(text, &length);
    if (buffer == nullptr) {
        return -1;
    }

    return parse_iso(buffer, static_cast<std::size_t>(length), instant) == ParseStatus::parsed ? 1 : 0;
}

template <std::int64_t units_per_second>
int parse_python_text(PyObject* text, PyObject* utc, std::int64_t& value) {
    if (!PyBool_Check(utc)) {
        return 0;
    }
    IsoInstant instant;
    const int status = parse_python_instant(text, instant);
    if (status != 1) {
        return status;
    }
    if (utc == Py_False && !instant.has_offset) {
        return 0;
    }
    return convert_units<units_per_second>(instant, value) ? 1 : 0;
}

}  // namespace tsx

#endif
