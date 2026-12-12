#ifndef TSX_ISO_FORMAT_H
#define TSX_ISO_FORMAT_H

#include <cstring>
#include <ctime>

#include "_iso_parser.h"

namespace tsx {

enum class FormatMode { extended, basic, date, utc };
enum class Timespec { automatic, hours, minutes, seconds, milliseconds, microseconds, nanoseconds, invalid };

#ifdef GRAALVM_PYTHON
inline PyObject* int_payload(PyObject* value)
{
    // GraalPy's PyNumber_Index can call an unimplemented _PyLong_Copy for subtypes.
    return PyLong_CheckExact(value) ? Py_NewRef(value)
        : PyObject_CallMethod(reinterpret_cast<PyObject*>(&PyLong_Type), "__index__", "O", value);
}
#endif

inline Timespec read_timespec(PyObject* value)
{
    if (!PyUnicode_CheckExact(value) || !PyUnicode_IS_ASCII(value)) {
        return Timespec::invalid;
    }
    const auto* text = reinterpret_cast<const char*>(PyUnicode_1BYTE_DATA(value));
    const auto length = PyUnicode_GET_LENGTH(value);
    if (length == 4 && std::memcmp(text, "auto", 4) == 0) {
        return Timespec::automatic;
    }
    if (length == 5 && std::memcmp(text, "hours", 5) == 0) {
        return Timespec::hours;
    }
    if (length == 7) {
        if (std::memcmp(text, "minutes", 7) == 0) {
            return Timespec::minutes;
        }
        if (std::memcmp(text, "seconds", 7) == 0) {
            return Timespec::seconds;
        }
    }
    if (length == 11 && std::memcmp(text, "nanoseconds", 11) == 0) {
        return Timespec::nanoseconds;
    }
    if (length == 12) {
        if (std::memcmp(text, "milliseconds", 12) == 0) {
            return Timespec::milliseconds;
        }
        if (std::memcmp(text, "microseconds", 12) == 0) {
            return Timespec::microseconds;
        }
    }
    return Timespec::invalid;
}

struct CivilDate {
    int year;
    int month;
    int day;
};

inline CivilDate civil_date(int days_since_epoch)
{
    // Use March-based years in 400-year Gregorian cycles so leap days fall at year-end.
    const int days = days_since_epoch + 719468;
    const int era = (days >= 0 ? days : days - 146096) / 146097;
    const int day_of_era = days - era * 146097;
    const int year_of_era = (day_of_era - day_of_era / 1460 + day_of_era / 36524 - day_of_era / 146096) / 365;
    const int day_of_year = day_of_era - (365 * year_of_era + year_of_era / 4 - year_of_era / 100);
    const int march_month = (5 * day_of_year + 2) / 153;
    const int month = march_month + (march_month < 10 ? 3 : -9);
    return {year_of_era + era * 400 + (month <= 2), month, day_of_year - (153 * march_month + 2) / 5 + 1};
}

inline void write_pair(char*& output, int value)
{
    *output++ = static_cast<char>('0' + value / 10);
    *output++ = static_cast<char>('0' + value % 10);
}

template <int width>
void write_fraction(int value, char*& output)
{
    *output++ = '.';
    for (int digit = width - 1; digit >= 0; --digit) {
        output[digit] = static_cast<char>('0' + value % 10);
        value /= 10;
    }
    output += width;
}

inline bool split_wide_nanoseconds(PyObject* value, std::int64_t& seconds, int& fraction) {
#if PY_VERSION_HEX >= 0x030D0000
    unsigned char bytes[9];
    const auto size = PyLong_AsNativeBytes(value, bytes, sizeof(bytes), Py_ASNATIVEBYTES_LITTLE_ENDIAN);
    if (size < 0) {
        return false;
    }
    if (static_cast<std::size_t>(size) > sizeof(bytes)) {
        PyErr_SetString(PyExc_ValueError, "timestamp is outside the supported date range");
        return false;
    }

    // Divide the signed high word first. Its non-negative remainder and the
    // low word combine into a number that fits in int64 for the second division.
    std::int64_t high = bytes[8] < 128 ? bytes[8] : bytes[8] - 256;
    std::int64_t low = 0;
    for (int i = 7; i >= 4; --i) {
        high = high * 256 + bytes[i];
    }
    for (int i = 3; i >= 0; --i) {
        low = low * 256 + bytes[i];
    }
    constexpr std::int64_t word_base = std::int64_t{1} << 32;
    auto quotient = high / nanos_per_second;
    auto remainder = high % nanos_per_second;
    if (remainder < 0) {
        --quotient;
        remainder += nanos_per_second;
    }
    const auto bottom = remainder * word_base + low;
    seconds = quotient * word_base + bottom / nanos_per_second;
    fraction = static_cast<int>(bottom % nanos_per_second);
    return true;
#else
    // Index copies an int subclass to an exact int, so divmod cannot call an override.
#ifdef GRAALVM_PYTHON
    PyObject* integer = int_payload(value);
#else
    PyObject* integer = PyNumber_Index(value);
#endif
    PyObject* scale = PyLong_FromLong(nanos_per_second);
    PyObject* parts = integer != nullptr && scale != nullptr ? PyNumber_Divmod(integer, scale) : nullptr;
    Py_XDECREF(integer);
    Py_XDECREF(scale);
    if (parts == nullptr) {
        return false;
    }
    int overflow;
    seconds = PyLong_AsLongLongAndOverflow(PyTuple_GET_ITEM(parts, 0), &overflow);
    fraction = static_cast<int>(PyLong_AsLong(PyTuple_GET_ITEM(parts, 1)));
    Py_DECREF(parts);
    if (overflow) {
        PyErr_SetString(PyExc_ValueError, "timestamp is outside the supported date range");
        return false;
    }
    return !PyErr_Occurred();
#endif
}

template <FormatMode mode>
PyObject* write_iso_timestamp(PyObject* timestamp, std::int64_t units, long digits, char sep, Timespec timespec, bool zulu)
{
    constexpr bool extended = mode == FormatMode::extended || mode == FormatMode::utc;
    int overflow;
    const auto value = PyLong_AsLongLongAndOverflow(timestamp, &overflow);
    const bool preserve_nanoseconds = timespec == Timespec::nanoseconds || mode == FormatMode::basic;
    std::int64_t seconds;
    int fraction;
    if (overflow) {
        if (units != nanos_per_second) {
            PyErr_SetString(PyExc_OverflowError, "timestamp does not fit in signed 64 bits");
            return nullptr;
        }
        if (!split_wide_nanoseconds(timestamp, seconds, fraction)) {
            return nullptr;
        }
    } else {
        if (value == -1 && PyErr_Occurred()) {
            return nullptr;
        }
        if (timespec == Timespec::nanoseconds && value == (std::numeric_limits<std::int64_t>::min)()) {
            const char missing[] = {'N', 'a', sep, 'Z'};
            return PyUnicode_FromStringAndSize(missing, sizeof(missing));
        }
        seconds = value / units;
        fraction = static_cast<int>(value % units);
        if (fraction < 0) {
            --seconds;
            fraction += units;
        }
    }
    if (units == nanos_per_second && !preserve_nanoseconds) {
        // The datetime-based APIs historically round to microseconds with exact ties down.
        fraction = (fraction + 499) / 1000;
        if (fraction == 1000000) {
            if (seconds == (std::numeric_limits<std::int64_t>::max)()) {
                PyErr_SetString(PyExc_ValueError, "timestamp is outside the supported date range");
                return nullptr;
            }
            ++seconds;
            fraction = 0;
        }
    }

    constexpr int min_day = -days_before_year(1970);
    constexpr int end_day = days_before_year(10000) + min_day;
    const bool allow_year_zero = units == nanos_per_second && (mode == FormatMode::basic || timespec == Timespec::nanoseconds);
    const int first_day = min_day + (allow_year_zero ? days_before_year(0) : 0);
    if (seconds < first_day * seconds_per_day || seconds >= end_day * seconds_per_day) {
        PyErr_SetString(PyExc_ValueError, "timestamp is outside the supported date range");
        return nullptr;
    }
    if (!extended && !allow_year_zero && seconds < (days_before_year(1000) + min_day) * seconds_per_day) {
        PyErr_SetString(PyExc_ValueError, "dates before year 1000 are unsupported");
        return nullptr;
    }
    if (units == 1) {
        // iTS.as_dt uses datetime.fromtimestamp, whose range depends on platform and Python version.
#ifdef _WIN32
        constexpr auto end_crt_second = (days_before_year(3001) + min_day) * seconds_per_day;
        if (seconds < 0 || seconds >= end_crt_second) {
            Py_RETURN_NONE;
        }
#endif
        if (std::numeric_limits<std::time_t>::digits < 63
            && (seconds < static_cast<std::int64_t>((std::numeric_limits<std::time_t>::min)())
                || seconds > static_cast<std::int64_t>((std::numeric_limits<std::time_t>::max)()))) {
            Py_RETURN_NONE;
        }
    }
    int days = static_cast<int>(seconds / seconds_per_day);
    int day_second = static_cast<int>(seconds % seconds_per_day);
    if (day_second < 0) {
        --days;
        day_second += static_cast<int>(seconds_per_day);
    }
    const CivilDate date = civil_date(days);
    char buffer[30];
    char* output = buffer;
    write_pair(output, date.year / 100);
    write_pair(output, date.year % 100);
    if (extended || (mode == FormatMode::date && sep != '\0')) {
        *output++ = extended ? '-' : sep;
    }
    write_pair(output, date.month);
    if (extended || (mode == FormatMode::date && sep != '\0')) {
        *output++ = extended ? '-' : sep;
    }
    write_pair(output, date.day);
    if (mode != FormatMode::date) {
        if (extended || sep != '\0') {
            *output++ = sep;
        }
        write_pair(output, day_second / 3600);
        if (timespec != Timespec::hours) {
            if (extended) {
                *output++ = ':';
            }
            write_pair(output, day_second / 60 % 60);
        }
        if (timespec != Timespec::hours && timespec != Timespec::minutes) {
            if (extended) {
                *output++ = ':';
            }
            write_pair(output, day_second % 60);
        }

        const int precision = digits == 9 && !preserve_nanoseconds ? 6 : static_cast<int>(digits);
        if (timespec == Timespec::automatic) {
            if (mode == FormatMode::utc || (mode == FormatMode::extended && units == nanos_per_second)) {
                timespec = fraction == 0 ? Timespec::seconds : Timespec::microseconds;
            } else {
                timespec = precision == 9 ? Timespec::nanoseconds : precision == 6 ? Timespec::microseconds
                    : precision == 3 ? Timespec::milliseconds : Timespec::seconds;
            }
        }
        switch (timespec) {
        case Timespec::milliseconds:
            write_fraction<3>(precision == 6 ? fraction / 1000 : fraction, output);
            break;
        case Timespec::microseconds:
            write_fraction<6>(precision == 3 ? fraction * 1000 : fraction, output);
            break;
        case Timespec::nanoseconds:
            write_fraction<9>(fraction, output);
            break;
        default:
            break;
        }
    }
    if (zulu) {
        *output++ = 'Z';
    }
    return PyUnicode_FromStringAndSize(buffer, output - buffer);
}

template <FormatMode mode, bool nanosecond_default = false>
PyObject* format_units(PyObject* timestamp, std::int64_t units, long digits, PyObject* separator, PyObject* option)
{
    constexpr bool extended = mode == FormatMode::extended || mode == FormatMode::utc;
    char sep = 'T';
    Timespec timespec = Timespec::automatic;
    bool zulu = true;
    if (mode != FormatMode::utc) {
        if (separator == nullptr) {
            sep = extended ? 'T' : '-';
        } else {
            if (!PyUnicode_Check(separator)) {
                PyErr_SetString(PyExc_TypeError, "separator must be a string");
                return nullptr;
            }
            if (!PyUnicode_IS_ASCII(separator)) {
                PyErr_SetString(PyExc_ValueError, "separator must be ASCII");
                return nullptr;
            }
            const auto length = PyUnicode_GET_LENGTH(separator);
            if (length > 1 || (extended && length != 1)) {
                PyErr_SetString(PyExc_ValueError, extended ? "separator must contain exactly one character" : "separator must contain at most one character");
                return nullptr;
            }
            sep = length == 1 ? static_cast<char>(PyUnicode_1BYTE_DATA(separator)[0]) : '\0';
            if (!extended && length == 1 && (sep == '%' || sep == '\0')) {
                PyErr_SetString(PyExc_ValueError, "separator cannot be '%' or NUL");
                return nullptr;
            }
        }
        if (extended) {
            timespec = option == nullptr ? Timespec::automatic : read_timespec(option);
            if (nanosecond_default && timespec == Timespec::automatic) {
                timespec = Timespec::nanoseconds;
            }
            if (timespec == Timespec::invalid || (timespec == Timespec::nanoseconds && units != nanos_per_second)) {
                Py_RETURN_NONE;
            }
            if (sep == '+' && timespec != Timespec::nanoseconds) {
                // The datetime formatter's UTC replacement also affects midnight with '+' as the separator.
                Py_RETURN_NONE;
            }
        } else {
            if (option != Py_True && option != Py_False) {
                PyErr_SetString(PyExc_TypeError, "use_zulu must be a bool");
                return nullptr;
            }
            zulu = option == Py_True;
        }
    }

    return write_iso_timestamp<mode>(timestamp, units, digits, sep, timespec, zulu);
}

template <FormatMode mode>
PyObject* format_timestamp(PyObject*, PyObject* const* args, Py_ssize_t size)
{
    constexpr Py_ssize_t expected_size = mode == FormatMode::utc ? 2 : 4;
    if (size != expected_size) {
        PyErr_Format(PyExc_TypeError, "expected %zd positional arguments", expected_size);
        return nullptr;
    }
    if (!PyLong_Check(args[0])) {
        PyErr_SetString(PyExc_TypeError, "timestamp must be an integer");
        return nullptr;
    }
    const long digits = PyLong_AsLong(args[1]);
    if (digits == -1 && PyErr_Occurred()) {
        return nullptr;
    }
    std::int64_t units;
    switch (digits) {
    case 0:
        units = 1;
        break;
    case 3:
        units = 1000;
        break;
    case 6:
        units = 1000000;
        break;
    case 9:
        units = nanos_per_second;
        break;
    default:
        Py_RETURN_NONE;
    }
    return format_units<mode>(args[0], units, digits, mode == FormatMode::utc ? nullptr : args[2],
        mode == FormatMode::utc ? nullptr : args[3]);
}

}  // namespace tsx

#endif
