#ifndef TSX_ISO_PYTHON_H
#define TSX_ISO_PYTHON_H

#include <Python.h>

#include <cmath>
#include <limits>

#include "_iso_parser.h"

namespace tsx {

inline double legacy_seconds(const IsoInstant& instant) {
    constexpr std::int64_t micros_per_second = 1000000;
    const auto microseconds = instant.seconds * micros_per_second + instant.nanoseconds / 1000;
    constexpr std::int64_t exact_double_limit = std::int64_t{1} << 53;
    if (microseconds >= -exact_double_limit && microseconds <= exact_double_limit) {
        return static_cast<double>(microseconds) / micros_per_second;
    }

    // datetime.timestamp() divides exact integers. For distant dates, round the
    // fractional second directly to a binary64 step to avoid rounding twice.
    const auto magnitude = microseconds < 0 ? -microseconds : microseconds;
    const double whole_seconds = static_cast<double>(magnitude / micros_per_second);
    int exponent;
    std::frexp(whole_seconds, &exponent);
    const int shift = std::numeric_limits<double>::digits - exponent;
    const auto scaled_fraction = (magnitude % micros_per_second) << shift;
    auto steps = scaled_fraction / micros_per_second;
    const auto remainder = scaled_fraction % micros_per_second;
    if (remainder > micros_per_second / 2 || (remainder == micros_per_second / 2 && steps % 2 != 0)) {
        ++steps;
    }
    const double seconds = whole_seconds + std::ldexp(static_cast<double>(steps), -shift);
    return microseconds < 0 ? -seconds : seconds;
}

template <int digits>
std::int64_t round_datetime_units(const IsoInstant& instant) {
    constexpr double units = digits == 0 ? 1.0 : digits == 3 ? 1000.0 : 1000000.0;
    const double scaled = legacy_seconds(instant) * units;
    auto value = static_cast<std::int64_t>(scaled);
    const double fraction = scaled - static_cast<double>(value);
    // Python round() resolves halfway cases toward the even integer.
    if (fraction > 0.5 || (fraction == 0.5 && value % 2 != 0)) {
        ++value;
    } else if (fraction < -0.5 || (fraction == -0.5 && value % 2 != 0)) {
        --value;
    }
    return value;
}

inline int parse_python_instant(PyObject* text, IsoInstant& instant, bool allow_year_zero = false) {
    // Read the stored text directly, including str subclasses, without Python hooks.
    if (!PyUnicode_Check(text) || !PyUnicode_IS_ASCII(text)) {
        return 0;
    }

    Py_ssize_t length;
    const char* buffer = PyUnicode_AsUTF8AndSize(text, &length);
    if (buffer == nullptr) {
        return -1;
    }

    const auto size = static_cast<std::size_t>(length);
    const auto status = parse_iso(buffer, size, instant, allow_year_zero);
    if (status != ParseStatus::unsupported) {
        return status == ParseStatus::parsed ? 1 : 0;
    }
    return parse_basic_iso(buffer, size, instant, allow_year_zero) == ParseStatus::parsed ? 1 : 0;
}

inline PyObject* instant_nanoseconds(const IsoInstant& instant) {
    std::int64_t value;
    if (convert_units<nanos_per_second>(instant, value)) {
        return PyLong_FromLongLong(value);
    }

#if PY_VERSION_HEX >= 0x030D0000
    // Calendar nanoseconds fit in 72 signed bits. Scale two 32-bit words
    // separately, then write the result in little-endian two's complement.
    constexpr std::int64_t word_base = std::int64_t{1} << 32;
    const auto seconds_low = static_cast<std::uint32_t>(instant.seconds);
    const auto seconds_high = (instant.seconds - seconds_low) / word_base;
    const auto low = static_cast<std::uint64_t>(seconds_low) * nanos_per_second + instant.nanoseconds;
    const auto high = static_cast<std::uint64_t>(seconds_high * nanos_per_second + static_cast<std::int64_t>(low >> 32));
    unsigned char bytes[9];
    for (unsigned i = 0; i < 4; ++i) {
        bytes[i] = static_cast<unsigned char>(low >> (i * 8));
    }
    for (unsigned i = 0; i < 5; ++i) {
        bytes[i + 4] = static_cast<unsigned char>(high >> (i * 8));
    }
    return PyLong_FromNativeBytes(bytes, sizeof(bytes), Py_ASNATIVEBYTES_LITTLE_ENDIAN);
#else
    // Older CPython versions can assemble the exact count using integer arithmetic.
    PyObject* seconds = PyLong_FromLongLong(instant.seconds);
    PyObject* scale = PyLong_FromLong(nanos_per_second);
    PyObject* whole = seconds != nullptr && scale != nullptr ? PyNumber_Multiply(seconds, scale) : nullptr;
    Py_XDECREF(seconds);
    Py_XDECREF(scale);
    if (whole == nullptr || instant.nanoseconds == 0) {
        return whole;
    }
    PyObject* fraction = PyLong_FromLong(instant.nanoseconds);
    PyObject* result = fraction != nullptr ? PyNumber_Add(whole, fraction) : nullptr;
    Py_DECREF(whole);
    Py_XDECREF(fraction);
    return result;
#endif
}

inline int parse_python_text(PyObject* text, PyObject* utc, IsoInstant& instant, bool allow_year_zero = false) {
    if (!PyBool_Check(utc)) {
        return 0;
    }
    const int status = parse_python_instant(text, instant, allow_year_zero);
    if (status != 1) {
        return status;
    }
    return utc == Py_False && !instant.has_offset ? 0 : 1;
}

template <std::int64_t units_per_second>
int parse_python_text(PyObject* text, PyObject* utc, std::int64_t& value) {
    IsoInstant instant;
    const int status = parse_python_text(text, utc, instant);
    if (status != 1) {
        return status;
    }
    return convert_units<units_per_second>(instant, value) ? 1 : 0;
}

}  // namespace tsx

#endif
