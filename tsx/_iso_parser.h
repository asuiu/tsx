#ifndef TSX_ISO_PARSER_H
#define TSX_ISO_PARSER_H

#include <cstddef>
#include <cstdint>
#include <cstring>
#include <limits>

namespace tsx {

constexpr std::int64_t nanos_per_second = 1000000000;
constexpr std::int64_t seconds_per_day = 86400;

enum class ParseStatus { parsed, unsupported, invalid };

struct IsoInstant {
    std::int64_t seconds;
    int nanoseconds;
    bool has_offset;
};

inline bool is_digit(char value) {
    return value >= '0' && value <= '9';
}

inline int read_pair(const char* digits) {
    if (!is_digit(digits[0]) || !is_digit(digits[1])) {
        return -1;
    }
    return (digits[0] - '0') * 10 + (digits[1] - '0');
}

inline bool is_leap(int year) {
    return year % 4 == 0 && (year % 100 != 0 || year % 400 == 0);
}

constexpr int days_before_year(int year) {
    return year == 0 ? -366 : 365 * (year - 1) + (year - 1) / 4 - (year - 1) / 100 + (year - 1) / 400;
}

inline ParseStatus parse_iso(const char* text, std::size_t length, IsoInstant& instant, bool allow_year_zero = false) {
    if (length < 19 || length > 35 || text[4] != '-' || text[7] != '-' || text[13] != ':' || text[16] != ':'
        || (text[10] != 'T' && text[10] != 't' && text[10] != ' ')) {
        return ParseStatus::unsupported;
    }

    std::size_t cursor = 19;
    int nanoseconds = 0;
    if (cursor < length && text[cursor] == '.') {
        const std::size_t fraction_start = ++cursor;
        while (cursor < length && is_digit(text[cursor])) {
            if (cursor - fraction_start == 9) {
                return ParseStatus::unsupported;
            }
            nanoseconds = nanoseconds * 10 + text[cursor++] - '0';
        }
        constexpr int power_of_ten[] = {1000000000, 100000000, 10000000, 1000000, 100000, 10000, 1000, 100, 10, 1};
        if (cursor == fraction_start) {
            return ParseStatus::unsupported;
        }
        nanoseconds *= power_of_ten[cursor - fraction_start];
    }

    const bool has_offset = cursor < length;
    int offset = 0;
    if (has_offset) {
        const char designator = text[cursor];
        if ((designator == '+' || designator == '-') && length - cursor == 6 && text[cursor + 3] == ':') {
            const int hours = read_pair(text + cursor + 1);
            const int minutes = read_pair(text + cursor + 4);
            if (hours < 0 || hours > 23 || minutes < 0 || minutes > 59) {
                return ParseStatus::unsupported;
            }
            offset = (hours * 60 + minutes) * 60;
            if (designator == '-') {
                offset = -offset;
            }
        } else if (designator != 'Z' || length - cursor != 1) {
            return ParseStatus::unsupported;
        }
    }

    const int century = read_pair(text);
    const int year_in_century = read_pair(text + 2);
    const int year = century * 100 + year_in_century;
    const int month = read_pair(text + 5);
    const int day = read_pair(text + 8);
    const int hour = read_pair(text + 11);
    const int minute = read_pair(text + 14);
    const int second = read_pair(text + 17);
    constexpr int month_lengths[] = {31, 28, 31, 30, 31, 30, 31, 31, 30, 31, 30, 31};
    constexpr int days_before_month[] = {0, 31, 59, 90, 120, 151, 181, 212, 243, 273, 304, 334};
    if (century < 0 || year_in_century < 0 || (!allow_year_zero && year == 0) || month < 1 || month > 12 || day < 1
        || hour < 0 || hour > 23 || minute < 0 || minute > 59 || second < 0 || second > 59) {
        return ParseStatus::invalid;
    }
    const bool leap = is_leap(year);
    if (day > month_lengths[month - 1] + (leap && month == 2)) {
        return ParseStatus::invalid;
    }

    const int days = days_before_year(year) - days_before_year(1970) + days_before_month[month - 1] + (leap && month > 2) + day - 1;
    instant = {days * seconds_per_day + hour * 3600 + minute * 60 + second - offset, nanoseconds, has_offset};
    // The legacy parser's handling of UTC rollover at datetime's year bounds depends on the input form.
    const auto min_second = (days_before_year(year == 0 ? 0 : 1) - days_before_year(1970)) * seconds_per_day;
    constexpr auto end_second = (days_before_year(10000) - days_before_year(1970)) * seconds_per_day;
    if (instant.seconds < min_second || instant.seconds >= end_second) {
        return ParseStatus::unsupported;
    }
    return ParseStatus::parsed;
}

inline ParseStatus parse_basic_iso(const char* text, std::size_t length, IsoInstant& instant, bool allow_year_zero = false) {
    const bool minute_utc = length == 14 && text[13] == 'Z';
    if ((!minute_utc && length < 15) || length > 31 || (text[8] != 'T' && text[8] != 't' && text[8] != ' ' && text[8] != '-')) {
        return ParseStatus::unsupported;
    }

    // Expand YYYYMMDDxHHMMSS for the same calendar, fraction and offset checks.
    char extended[35];
    std::memcpy(extended, text, 4);
    extended[4] = '-';
    std::memcpy(extended + 5, text + 4, 2);
    extended[7] = '-';
    std::memcpy(extended + 8, text + 6, 2);
    extended[10] = text[8] == '-' ? 'T' : text[8];
    std::memcpy(extended + 11, text + 9, 2);
    extended[13] = ':';
    std::memcpy(extended + 14, text + 11, 2);
    extended[16] = ':';
    if (minute_utc) {
        std::memcpy(extended + 17, "00Z", 3);
        return parse_iso(extended, 20, instant, allow_year_zero);
    }
    std::memcpy(extended + 17, text + 13, length - 13);
    return parse_iso(extended, length + 4, instant, allow_year_zero);
}

template <std::int64_t units_per_second>
bool convert_units(const IsoInstant& instant, std::int64_t& value) {
    const auto fraction = instant.nanoseconds / (nanos_per_second / units_per_second);
    if (instant.seconds < 0) {
        // Move one second into the remainder so the product fits even at INT64_MIN.
        const auto seconds = instant.seconds + 1;
        const auto remainder = units_per_second - fraction;
        if (seconds < ((std::numeric_limits<std::int64_t>::min)() + remainder) / units_per_second) {
            return false;
        }
        value = seconds * units_per_second - remainder;
    } else {
        if (instant.seconds > ((std::numeric_limits<std::int64_t>::max)() - fraction) / units_per_second) {
            return false;
        }
        value = instant.seconds * units_per_second + fraction;
    }
    return true;
}

}  // namespace tsx

#endif
