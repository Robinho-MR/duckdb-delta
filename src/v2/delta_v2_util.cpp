#include "delta_v2.hpp"

#include <algorithm>
#include <cctype>
#include <cstdio>
#include <random>

namespace delta_v2 {

std::string SQLString(const std::string &text) {
	std::string result = "'";
	for (auto c : text) {
		result += c == '\'' ? std::string("''") : std::string(1, c);
	}
	return result + "'";
}

std::string SQLIdentifier(const std::string &text) {
	std::string result = "\"";
	for (auto c : text) {
		result += c == '"' ? std::string("\"\"") : std::string(1, c);
	}
	return result + "\"";
}

std::string Lower(std::string text) {
	std::transform(text.begin(), text.end(), text.begin(),
	               [](unsigned char c) { return static_cast<char>(std::tolower(c)); });
	return text;
}

bool StartsWith(const std::string &text, const std::string &prefix) {
	return text.size() >= prefix.size() && text.compare(0, prefix.size(), prefix) == 0;
}

bool EndsWith(const std::string &text, const std::string &suffix) {
	return text.size() >= suffix.size() && text.compare(text.size() - suffix.size(), suffix.size(), suffix) == 0;
}

std::vector<std::vector<Value>> FetchAll(QueryResult result) {
	std::vector<std::vector<Value>> rows;
	while (true) {
		auto chunk = result.FetchChunk();
		if (!chunk || chunk.GetRowCount() == 0) {
			break;
		}
		std::vector<Vector> vectors;
		for (idx_t c = 0; c < chunk.GetVectorCount(); c++) {
			vectors.push_back(chunk.GetVector(c));
		}
		for (idx_t r = 0; r < chunk.GetRowCount(); r++) {
			std::vector<Value> row;
			for (auto &vector : vectors) {
				row.push_back(vector.GetValue(r));
			}
			rows.push_back(std::move(row));
		}
	}
	return rows;
}

std::vector<std::vector<Value>> QueryInTransaction(Context &context, const std::string &sql) {
	auto connection = context.ConnectInTransaction();
	return FetchAll(connection.Execute(sql));
}

std::string GetText(const Value &value) {
	return value.IsNull() ? std::string() : value.ToText();
}

void DeltaLog(Context &context, LogLevel level, const std::string &type, const std::string &message) {
	context.Log(level, message, type);
}

std::optional<Value> GetSetting(Context &context, const std::string &name) {
	auto option = context.GetConfig().TryGetOption(name);
	if (!option) {
		return std::nullopt;
	}
	return std::move(option->value);
}

int64_t DaysFromCivil(int64_t y, int64_t m, int64_t d) {
	y -= m <= 2;
	auto era = (y >= 0 ? y : y - 399) / 400;
	auto yoe = y - era * 400;
	auto doy = (153 * (m + (m > 2 ? -3 : 9)) + 2) / 5 + d - 1;
	auto doe = yoe * 365 + yoe / 4 - yoe / 100 + doy;
	return era * 146097 + doe - 719468;
}

CivilTime ToCivil(int64_t epoch_micros) {
	constexpr int64_t MICROS_PER_DAY = 86400000000LL;
	auto days = epoch_micros / MICROS_PER_DAY;
	auto micros_of_day = epoch_micros % MICROS_PER_DAY;
	if (micros_of_day < 0) {
		micros_of_day += MICROS_PER_DAY;
		days--;
	}
	auto z = days + 719468;
	auto era = (z >= 0 ? z : z - 146096) / 146097;
	auto doe = z - era * 146097;
	auto yoe = (doe - doe / 1460 + doe / 36524 - doe / 146096) / 365;
	auto y = yoe + era * 400;
	auto doy = doe - (365 * yoe + yoe / 4 - yoe / 100);
	auto mp = (5 * doy + 2) / 153;
	auto d = doy - (153 * mp + 2) / 5 + 1;
	auto m = mp < 10 ? mp + 3 : mp - 9;
	if (m <= 2) {
		y++;
	}
	CivilTime result;
	result.year = y;
	result.month = m;
	result.day = d;
	result.hour = micros_of_day / 3600000000LL;
	result.minute = micros_of_day / 60000000LL % 60;
	result.second = micros_of_day / 1000000LL % 60;
	result.micros = micros_of_day % 1000000LL;
	return result;
}

std::string FormatTimestamp(int64_t epoch_micros) {
	auto civil = ToCivil(epoch_micros);
	char buffer[80];
	snprintf(buffer, sizeof(buffer), "%04lld-%02lld-%02lld %02lld:%02lld:%02lld", static_cast<long long>(civil.year),
	         static_cast<long long>(civil.month), static_cast<long long>(civil.day), static_cast<long long>(civil.hour),
	         static_cast<long long>(civil.minute), static_cast<long long>(civil.second));
	std::string result(buffer);
	if (civil.micros != 0) {
		snprintf(buffer, sizeof(buffer), ".%06lld", static_cast<long long>(civil.micros));
		std::string fraction(buffer);
		while (fraction.back() == '0') {
			fraction.pop_back();
		}
		result += fraction;
	}
	return result;
}

bool ParseTimestamp(const std::string &text, int64_t &epoch_micros, bool &has_offset) {
	size_t pos = 0;
	auto number = [&](size_t digits, int64_t &out) {
		if (pos + digits > text.size()) {
			return false;
		}
		out = 0;
		for (size_t i = 0; i < digits; i++) {
			auto c = text[pos + i];
			if (c < '0' || c > '9') {
				return false;
			}
			out = out * 10 + (c - '0');
		}
		pos += digits;
		return true;
	};
	auto expect = [&](char c) {
		if (pos < text.size() && text[pos] == c) {
			pos++;
			return true;
		}
		return false;
	};
	bool negative_year = expect('-');
	int64_t year, month, day, hour = 0, minute = 0, second = 0, micros = 0;
	size_t year_start = pos;
	while (pos < text.size() && std::isdigit(static_cast<unsigned char>(text[pos]))) {
		pos++;
	}
	if (pos - year_start < 4) {
		return false;
	}
	year = std::stoll(text.substr(year_start, pos - year_start));
	if (negative_year) {
		year = -year;
	}
	if (!expect('-') || !number(2, month) || !expect('-') || !number(2, day)) {
		return false;
	}
	if (expect(' ') || expect('T')) {
		if (!number(2, hour) || !expect(':') || !number(2, minute)) {
			return false;
		}
		if (expect(':') && !number(2, second)) {
			return false;
		}
		if (expect('.')) {
			int64_t scale = 100000;
			while (pos < text.size() && std::isdigit(static_cast<unsigned char>(text[pos]))) {
				micros += (text[pos] - '0') * scale;
				scale /= 10;
				pos++;
			}
		}
	}
	int64_t offset_micros = 0;
	has_offset = false;
	if (expect('Z')) {
		has_offset = true;
	} else if (pos < text.size() && (text[pos] == '+' || text[pos] == '-')) {
		auto sign = text[pos] == '-' ? -1 : 1;
		pos++;
		int64_t offset_hour, offset_minute = 0, offset_second = 0;
		if (!number(2, offset_hour)) {
			return false;
		}
		if (expect(':')) {
			if (!number(2, offset_minute)) {
				return false;
			}
			if (expect(':') && !number(2, offset_second)) {
				return false;
			}
		} else {
			int64_t compact;
			if (number(2, compact)) {
				offset_minute = compact;
			}
		}
		offset_micros = sign * ((offset_hour * 60 + offset_minute) * 60 + offset_second) * 1000000LL;
		has_offset = true;
	}
	while (pos < text.size() && text[pos] == ' ') {
		pos++;
	}
	if (EndsWith(text, " (BC)")) {
		year = 1 - year;
		pos = text.size();
	}
	if (pos != text.size()) {
		return false;
	}
	epoch_micros = ((DaysFromCivil(year, month, day) * 24 + hour) * 60 + minute) * 60 * 1000000LL + second * 1000000LL +
	               micros - offset_micros;
	return true;
}

std::string GenerateUUID() {
	thread_local std::mt19937_64 generator(std::random_device {}());
	auto high = generator();
	auto low = generator();
	high = (high & ~0xF000ULL) | 0x4000ULL;
	low = (low & ~(0xC000000000000000ULL)) | 0x8000000000000000ULL;
	char buffer[40];
	snprintf(buffer, sizeof(buffer), "%08llx-%04llx-%04llx-%04llx-%012llx", static_cast<unsigned long long>(high >> 32),
	         static_cast<unsigned long long>((high >> 16) & 0xFFFF), static_cast<unsigned long long>(high & 0xFFFF),
	         static_cast<unsigned long long>(low >> 48), static_cast<unsigned long long>(low & 0xFFFFFFFFFFFFULL));
	return buffer;
}

Value CopyValue(Factory &factory, const Value &value) {
	return value.Cast(factory, value.GetLogicalType());
}

} // namespace delta_v2
