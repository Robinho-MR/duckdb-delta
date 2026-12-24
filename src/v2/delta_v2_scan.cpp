#include "delta_v2.hpp"

#include <algorithm>
#include <atomic>
#include <functional>
#include <unordered_map>
#include <unordered_set>

namespace delta_v2 {

//===--------------------------------------------------------------------===//
// The schema of the reader: the columns of the table by field id, physical name or name
//===--------------------------------------------------------------------===//
namespace {

idx_t SchemaDepth(const std::vector<DeltaColumn> &columns) {
	idx_t depth = 0;
	for (auto &column : columns) {
		if (!column.children.empty()) {
			depth = std::max<idx_t>(depth, 1 + SchemaDepth(column.children));
		}
	}
	return depth;
}

std::string SchemaEntryType(const std::string &key_type, idx_t level, idx_t depth) {
	std::string result = "STRUCT(name VARCHAR, type VARCHAR, default_value VARCHAR";
	if (level < depth) {
		result += ", children MAP(" + key_type + ", " + SchemaEntryType(key_type, level + 1, depth) + ")";
	}
	return result + ")";
}

Value MakeSchemaMap(Factory &factory, const std::vector<DeltaColumn> &columns, ColumnMappingMode mode, idx_t level,
                    idx_t depth) {
	auto key_type = mode == ColumnMappingMode::ID ? "INTEGER" : "VARCHAR";
	std::vector<std::pair<Value, Value>> entries;
	auto varchar = factory.ParseType("VARCHAR");
	for (auto &column : columns) {
		std::vector<std::pair<std::string, Value>> fields;
		fields.emplace_back("name", Value::Create(factory, varchar_t(column.name)));
		fields.emplace_back("type", Value::Create(factory, varchar_t(column.type)));
		fields.emplace_back("default_value", Value::CreateNull(factory, varchar));
		if (level < depth) {
			auto children_type =
			    std::string("MAP(") + key_type + ", " + SchemaEntryType(key_type, level + 1, depth) + ")";
			fields.emplace_back("children", column.children.empty()
			                                    ? Value::CreateNull(factory, factory.ParseType(children_type))
			                                    : MakeSchemaMap(factory, column.children, mode, level + 1, depth));
		}
		Value key = Value::CreateNull(factory, varchar);
		if (mode == ColumnMappingMode::ID) {
			if (!column.field_id) {
				throw InvalidInputException("Column '" + column.name +
				                            "' has no column mapping id, which id mode requires");
			}
			key = Value::Create(factory, *column.field_id);
		} else if (mode == ColumnMappingMode::NAME) {
			key = Value::Create(factory, varchar_t(column.WrittenName()));
		} else {
			key = Value::Create(factory, varchar_t(column.name));
		}
		entries.emplace_back(std::move(key), Value::CreateStruct(factory, fields));
	}
	if (entries.empty()) {
		return Value::CreateMap(factory, factory.ParseType(key_type),
		                        factory.ParseType(SchemaEntryType(key_type, level, depth)));
	}
	return Value::CreateMap(factory, entries);
}

//! Whether delta_column_mapping_policy is 'lenient' (else 'strict'); read when a file without field ids is found
bool LenientColumnMapping(Context &context) {
	auto policy = GetSetting(context, COLUMN_MAPPING_POLICY_SETTING);
	auto text = policy && !policy->IsNull() ? Lower(policy->ToText()) : std::string("strict");
	if (text == "strict") {
		return false;
	}
	if (text == "lenient") {
		return true;
	}
	throw InvalidInputException("delta_column_mapping_policy must be 'strict' or 'lenient', not '" + policy->ToText() +
	                            "'");
}

//! An element of the parquet schema of a file
struct FileSchemaNode {
	std::string name;
	std::optional<int32_t> field_id;
	std::vector<FileSchemaNode> children;
};

//! Builds the node at rows[next] (in schema order) and its descendants
FileSchemaNode BuildFileSchemaNode(const std::vector<std::vector<Value>> &rows, idx_t begin, idx_t end, idx_t &next) {
	if (next >= end) {
		throw IOException("Truncated parquet schema");
	}
	auto &row = rows[next++];
	FileSchemaNode node;
	node.name = GetText(row[2]);
	if (!row[4].IsNull()) {
		node.field_id = static_cast<int32_t>(std::stoll(GetText(row[4])));
	}
	auto child_count = row[3].IsNull() ? 0 : std::stoull(GetText(row[3]));
	for (idx_t i = 0; i < child_count; i++) {
		node.children.push_back(BuildFileSchemaNode(rows, begin, end, next));
	}
	return node;
}

bool AllHaveFieldIds(const FileSchemaNode &root) {
	for (auto &column : root.children) {
		if (!column.field_id) {
			return false;
		}
	}
	return true;
}

std::string MatchName(const DeltaColumn &column, bool physical) {
	return Lower(physical ? column.physical_name : column.name);
}

//! Whether every column of the file has a table column of that physical (or logical) name, so name matching resolves
//! the whole file rather than part of it
bool CoveredByNames(const FileSchemaNode &root, const std::vector<DeltaColumn> &columns, bool physical) {
	std::unordered_set<std::string> names;
	for (auto &column : columns) {
		names.insert(MatchName(column, physical));
	}
	for (auto &column : root.children) {
		if (names.find(Lower(column.name)) == names.end()) {
			return false;
		}
	}
	return true;
}

void AddFieldIds(const FileSchemaNode &node, const DeltaColumn &column, const std::string &path, bool physical,
                 std::vector<std::pair<std::string, int32_t>> &out);

//! The field ids of the children of a file element, matched by name against the fields of a table struct
void AddStructFieldIds(const FileSchemaNode &node, const std::vector<DeltaColumn> &columns, const std::string &prefix,
                       bool physical, std::vector<std::pair<std::string, int32_t>> &out) {
	for (auto &column : columns) {
		auto name = MatchName(column, physical);
		for (auto &child : node.children) {
			if (Lower(child.name) == name) {
				AddFieldIds(child, column, (prefix.empty() ? "" : prefix + ".") + SQLIdentifier(child.name), physical,
				            out);
				break;
			}
		}
	}
}

//! A file element and its descendants take the ids of a table column, by the paths of the reader's columns. A list
//! element and a map's key and value are paired by position; the paths the reader does not have are ignored
void AddFieldIds(const FileSchemaNode &node, const DeltaColumn &column, const std::string &path, bool physical,
                 std::vector<std::pair<std::string, int32_t>> &out) {
	if (column.field_id) {
		out.emplace_back(path, *column.field_id);
	}
	if (column.nested == "STRUCT") {
		AddStructFieldIds(node, column.children, path, physical, out);
	} else if ((column.nested == "LIST" || column.nested == "MAP") && node.children.size() == 1) {
		// the repeated group (`list`, `key_value`) holds the element, or the key and the value
		auto &repeated = node.children[0];
		auto group = path + "." + SQLIdentifier(repeated.name);
		if (column.nested == "LIST" && repeated.children.size() != 1) {
			// a two-level list: the repeated element is the element
			AddFieldIds(repeated, column.children[0], group, physical, out);
			return;
		}
		for (idx_t i = 0; i < column.children.size() && i < repeated.children.size(); i++) {
			auto &child = repeated.children[i];
			auto name = SQLIdentifier(child.name);
			AddFieldIds(child, column.children[i], path + "." + name, physical, out);
			AddFieldIds(child, column.children[i], group + "." + name, physical, out);
		}
	}
}

} // namespace

//===--------------------------------------------------------------------===//
// Filters: the predicate the kernel skips files with
//===--------------------------------------------------------------------===//
std::string DeltaFilter::ToString() const {
	std::string path;
	for (idx_t i = 0; i < column_path.size(); i++) {
		path += (i ? "." : "") + column_path[i];
	}
	switch (kind) {
	case Kind::COMPARE:
		return path + comparison + constants[0].ToSQLString();
	case Kind::IS_NULL:
		return path + " IS NULL";
	case Kind::IS_NOT_NULL:
		return path + " IS NOT NULL";
	case Kind::IN: {
		std::string result = path + " IN (";
		for (idx_t i = 0; i < constants.size(); i++) {
			result += (i ? ", " : "") + constants[i].ToSQLString();
		}
		return result + ")";
	}
	case Kind::AND:
	case Kind::OR: {
		std::string result = "(";
		for (idx_t i = 0; i < children.size(); i++) {
			result += (i ? (kind == Kind::AND ? " AND " : " OR ") : "") + children[i].ToString();
		}
		return result + ")";
	}
	}
	return std::string();
}

namespace {

bool IsNestedType(const LogicalType &type) {
	switch (type.GetTypeId()) {
	case LogicalTypeId::STRUCT:
	case LogicalTypeId::LIST:
	case LogicalTypeId::MAP:
	case LogicalTypeId::ARRAY:
	case LogicalTypeId::UNION:
		return true;
	default:
		return false;
	}
}

bool IsSupportedConstant(const Value &value) {
	if (value.IsNull()) {
		return false;
	}
	switch (value.GetLogicalType().GetTypeId()) {
	case LogicalTypeId::BOOLEAN:
	case LogicalTypeId::TINYINT:
	case LogicalTypeId::SMALLINT:
	case LogicalTypeId::INTEGER:
	case LogicalTypeId::BIGINT:
	case LogicalTypeId::FLOAT:
	case LogicalTypeId::DOUBLE:
	case LogicalTypeId::VARCHAR:
	case LogicalTypeId::DATE:
	case LogicalTypeId::TIMESTAMP:
	case LogicalTypeId::TIMESTAMP_TZ:
		return true;
	case LogicalTypeId::DECIMAL:
		return value.GetLogicalType().GetDecimalWidth() <= 38;
	default:
		return false;
	}
}

//! The column path a filter subject names: a column, or a field of a struct column below it
bool ResolveColumnPath(const Expression &expr, TableFunction::FilterPushdownInput &input, const DeltaScanData &data,
                       std::vector<std::string> &path) {
	if (expr.GetReturnType().GetTypeId() == LogicalTypeId::VARIANT) {
		// the kernel's predicates cannot name a VARIANT column
		return false;
	}
	if (expr.GetType() == ExpressionType::BOUND_COLUMN_REF) {
		auto index = input.GetColumnIndex(expr.GetColumnIndex());
		if (TableFunction::IsVirtualColumn(index) || index >= data.reader_columns.size()) {
			return false;
		}
		path.push_back(data.reader_columns[index]);
		return true;
	}
	if (expr.GetType() == ExpressionType::BOUND_FUNCTION && expr.GetChildCount() == 2 &&
	    expr.GetFunctionName() == "struct_extract") {
		auto field = expr.GetChild(1);
		if (field.GetType() != ExpressionType::VALUE_CONSTANT) {
			return false;
		}
		auto name = field.GetConstantValue();
		if (name.IsNull() || name.GetLogicalType().GetTypeId() != LogicalTypeId::VARCHAR) {
			return false;
		}
		if (!ResolveColumnPath(expr.GetChild(0), input, data, path)) {
			return false;
		}
		path.push_back(name.ToText());
		return true;
	}
	return false;
}

bool ConvertFilter(const Expression &expr, TableFunction::FilterPushdownInput &input, const DeltaScanData &data,
                   DeltaFilter &result) {
	auto type = expr.GetType();
	switch (type) {
	case ExpressionType::CONJUNCTION_AND:
	case ExpressionType::CONJUNCTION_OR: {
		result.kind = type == ExpressionType::CONJUNCTION_AND ? DeltaFilter::Kind::AND : DeltaFilter::Kind::OR;
		for (idx_t i = 0; i < expr.GetChildCount(); i++) {
			DeltaFilter child;
			if (ConvertFilter(expr.GetChild(i), input, data, child)) {
				result.children.push_back(std::move(child));
			} else if (type == ExpressionType::CONJUNCTION_OR) {
				// a child left out of an OR would skip the files only it matches
				return false;
			}
		}
		return !result.children.empty();
	}
	case ExpressionType::OPERATOR_IS_NULL:
	case ExpressionType::OPERATOR_IS_NOT_NULL:
		result.kind =
		    type == ExpressionType::OPERATOR_IS_NULL ? DeltaFilter::Kind::IS_NULL : DeltaFilter::Kind::IS_NOT_NULL;
		// the kernel's predicates name leaf columns only: a struct, list or map has no statistics of its own
		if (IsNestedType(expr.GetChild(0).GetReturnType())) {
			return false;
		}
		return ResolveColumnPath(expr.GetChild(0), input, data, result.column_path);
	case ExpressionType::COMPARE_IN: {
		result.kind = DeltaFilter::Kind::IN;
		if (!ResolveColumnPath(expr.GetChild(0), input, data, result.column_path)) {
			return false;
		}
		for (idx_t i = 1; i < expr.GetChildCount(); i++) {
			auto child = expr.GetChild(i);
			if (child.GetType() != ExpressionType::VALUE_CONSTANT) {
				return false;
			}
			auto value = child.GetConstantValue();
			if (!IsSupportedConstant(value)) {
				return false;
			}
			result.constants.push_back(std::move(value));
		}
		return !result.constants.empty();
	}
	case ExpressionType::COMPARE_BETWEEN: {
		// the bounds' inclusiveness is not exposed: skipping with inclusive bounds keeps every file that can match
		if (expr.GetChildCount() != 3) {
			return false;
		}
		result.kind = DeltaFilter::Kind::AND;
		const char *comparisons[] = {">=", "<="};
		for (idx_t i = 0; i < 2; i++) {
			auto bound = expr.GetChild(i + 1);
			if (bound.GetType() != ExpressionType::VALUE_CONSTANT) {
				return false;
			}
			DeltaFilter child;
			auto value = bound.GetConstantValue();
			if (!IsSupportedConstant(value) || !ResolveColumnPath(expr.GetChild(0), input, data, child.column_path)) {
				return false;
			}
			child.kind = DeltaFilter::Kind::COMPARE;
			child.comparison = comparisons[i];
			child.constants.push_back(std::move(value));
			result.children.push_back(std::move(child));
		}
		return true;
	}
	case ExpressionType::COMPARE_EQUAL:
	case ExpressionType::COMPARE_NOTEQUAL:
	case ExpressionType::COMPARE_LESSTHAN:
	case ExpressionType::COMPARE_GREATERTHAN:
	case ExpressionType::COMPARE_LESSTHANOREQUALTO:
	case ExpressionType::COMPARE_GREATERTHANOREQUALTO: {
		auto left = expr.GetChild(0);
		auto right = expr.GetChild(1);
		bool flipped = false;
		if (left.GetType() == ExpressionType::VALUE_CONSTANT) {
			std::swap(left, right);
			flipped = true;
		}
		if (right.GetType() != ExpressionType::VALUE_CONSTANT) {
			return false;
		}
		auto value = right.GetConstantValue();
		if (!IsSupportedConstant(value) || !ResolveColumnPath(left, input, data, result.column_path)) {
			return false;
		}
		static const std::pair<ExpressionType, std::pair<const char *, const char *>> OPERATORS[] = {
		    {ExpressionType::COMPARE_EQUAL, {"=", "="}},
		    {ExpressionType::COMPARE_NOTEQUAL, {"<>", "<>"}},
		    {ExpressionType::COMPARE_LESSTHAN, {"<", ">"}},
		    {ExpressionType::COMPARE_GREATERTHAN, {">", "<"}},
		    {ExpressionType::COMPARE_LESSTHANOREQUALTO, {"<=", ">="}},
		    {ExpressionType::COMPARE_GREATERTHANOREQUALTO, {">=", "<="}}};
		for (auto &entry : OPERATORS) {
			if (entry.first == type) {
				result.comparison = flipped ? entry.second.second : entry.second.first;
			}
		}
		result.kind = DeltaFilter::Kind::COMPARE;
		result.constants.push_back(std::move(value));
		return true;
	}
	default:
		return false;
	}
}

template <typename Callable>
const void *GetNextFromCallable(void *callable) {
	return reinterpret_cast<const void *>((*static_cast<Callable *>(callable))());
}

template <typename Callable>
ffi::EngineIterator MakeIterator(Callable &callable) {
	return {&callable, &GetNextFromCallable<Callable>};
}

//! Turns the filters into the kernel's predicate, inside the kernel's callback: nothing may throw here
struct PredicateBuilder : public ffi::EnginePredicate {
	explicit PredicateBuilder(const std::vector<DeltaFilter> &filters) : filters(filters) {
		predicate = this;
		visitor = Visit;
	}

	static uintptr_t Visit(void *data, ffi::KernelExpressionVisitorState *state) {
		auto &builder = *static_cast<PredicateBuilder *>(data);
		idx_t next = 0;
		auto get_next = [&]() -> uintptr_t {
			while (next < builder.filters.size()) {
				auto id = builder.VisitFilter(builder.filters[next++], state);
				if (id != ~uintptr_t(0)) {
					return id;
				}
			}
			return 0;
		};
		auto iterator = MakeIterator(get_next);
		return ffi::visit_predicate_and(state, &iterator);
	}

	uintptr_t Column(const std::vector<std::string> &path, ffi::KernelExpressionVisitorState *state) {
		std::vector<ffi::KernelStringSlice> parts;
		for (auto &part : path) {
			parts.push_back(ToDeltaString(part));
		}
		auto result = ffi::visit_expression_column(state, parts.data(), parts.size(), AllocateError);
		if (result.tag == ffi::ExternResult<uintptr_t>::Tag::Err) {
			Fail(result.err._0);
			return ~uintptr_t(0);
		}
		return result.ok._0;
	}

	void Fail(ffi::EngineError *error) {
		try {
			ThrowKernelError(error);
		} catch (std::exception &ex) {
			if (this->error.empty()) {
				this->error = ex.what();
			}
		}
	}

	uintptr_t Literal(const Value &value, ffi::KernelExpressionVisitorState *state) {
		try {
			switch (value.GetLogicalType().GetTypeId()) {
			case LogicalTypeId::BOOLEAN:
				return ffi::visit_expression_literal_bool(state, value.Get<bool>());
			case LogicalTypeId::TINYINT:
				return ffi::visit_expression_literal_byte(state, value.Get<int8_t>());
			case LogicalTypeId::SMALLINT:
				return ffi::visit_expression_literal_short(state, value.Get<int16_t>());
			case LogicalTypeId::INTEGER:
				return ffi::visit_expression_literal_int(state, value.Get<int32_t>());
			case LogicalTypeId::BIGINT:
				return ffi::visit_expression_literal_long(state, value.Get<int64_t>());
			case LogicalTypeId::FLOAT:
				return ffi::visit_expression_literal_float(state, value.Get<float>());
			case LogicalTypeId::DOUBLE:
				return ffi::visit_expression_literal_double(state, value.Get<double>());
			case LogicalTypeId::DATE:
				return ffi::visit_expression_literal_date(state, value.Get<date_t>().days);
			case LogicalTypeId::TIMESTAMP:
				return ffi::visit_expression_literal_timestamp_ntz(state, value.Get<timestamp_t>().micros);
			case LogicalTypeId::TIMESTAMP_TZ:
				return ffi::visit_expression_literal_timestamp(state, value.Get<timestamp_tz_t>().micros);
			case LogicalTypeId::VARCHAR: {
				strings.push_back(value.ToText());
				auto result = ffi::visit_expression_literal_string(state, ToDeltaString(strings.back()), AllocateError);
				if (result.tag == ffi::ExternResult<uintptr_t>::Tag::Err) {
					Fail(result.err._0);
					return ~uintptr_t(0);
				}
				return result.ok._0;
			}
			case LogicalTypeId::DECIMAL: {
				auto decimal = value.GetDecimal();
				auto result = ffi::visit_expression_literal_decimal(
				    state, static_cast<uint64_t>(decimal.value.upper), decimal.value.lower,
				    static_cast<uint8_t>(decimal.width), static_cast<uint8_t>(decimal.scale), AllocateError);
				if (result.tag == ffi::ExternResult<uintptr_t>::Tag::Err) {
					Fail(result.err._0);
					return ~uintptr_t(0);
				}
				return result.ok._0;
			}
			default:
				return ~uintptr_t(0);
			}
		} catch (std::exception &ex) {
			if (error.empty()) {
				error = ex.what();
			}
			return ~uintptr_t(0);
		}
	}

	uintptr_t VisitFilter(const DeltaFilter &filter, ffi::KernelExpressionVisitorState *state) {
		switch (filter.kind) {
		case DeltaFilter::Kind::AND:
		case DeltaFilter::Kind::OR: {
			idx_t next = 0;
			bool failed = false;
			auto get_next = [&]() -> uintptr_t {
				while (next < filter.children.size()) {
					auto id = VisitFilter(filter.children[next++], state);
					if (id != ~uintptr_t(0)) {
						return id;
					}
					failed = true;
				}
				return 0;
			};
			auto iterator = MakeIterator(get_next);
			auto result = filter.kind == DeltaFilter::Kind::AND ? ffi::visit_predicate_and(state, &iterator)
			                                                    : ffi::visit_predicate_or(state, &iterator);
			if (failed && filter.kind == DeltaFilter::Kind::OR) {
				// an OR without one of its children would skip the files only that child matches
				return ~uintptr_t(0);
			}
			return result;
		}
		case DeltaFilter::Kind::IS_NULL:
		case DeltaFilter::Kind::IS_NOT_NULL: {
			auto column = Column(filter.column_path, state);
			if (column == ~uintptr_t(0)) {
				return column;
			}
			auto is_null = ffi::visit_predicate_is_null(state, column);
			return filter.kind == DeltaFilter::Kind::IS_NULL ? is_null : ffi::visit_predicate_not(state, is_null);
		}
		case DeltaFilter::Kind::IN: {
			idx_t next = 0;
			bool failed = false;
			auto get_next = [&]() -> uintptr_t {
				if (next >= filter.constants.size()) {
					return 0;
				}
				auto column = Column(filter.column_path, state);
				auto literal = Literal(filter.constants[next++], state);
				if (column == ~uintptr_t(0) || literal == ~uintptr_t(0)) {
					failed = true;
					return 0;
				}
				return ffi::visit_predicate_eq(state, column, literal);
			};
			auto iterator = MakeIterator(get_next);
			auto result = ffi::visit_predicate_or(state, &iterator);
			return failed ? ~uintptr_t(0) : result;
		}
		case DeltaFilter::Kind::COMPARE: {
			auto column = Column(filter.column_path, state);
			auto literal = Literal(filter.constants[0], state);
			if (column == ~uintptr_t(0) || literal == ~uintptr_t(0)) {
				return ~uintptr_t(0);
			}
			auto &op = filter.comparison;
			if (op == "=") {
				return ffi::visit_predicate_eq(state, column, literal);
			} else if (op == "<>") {
				return ffi::visit_predicate_ne(state, column, literal);
			} else if (op == "<") {
				return ffi::visit_predicate_lt(state, column, literal);
			} else if (op == "<=") {
				return ffi::visit_predicate_le(state, column, literal);
			} else if (op == ">") {
				return ffi::visit_predicate_gt(state, column, literal);
			} else if (op == ">=") {
				return ffi::visit_predicate_ge(state, column, literal);
			}
			return ~uintptr_t(0);
		}
		}
		return ~uintptr_t(0);
	}

	const std::vector<DeltaFilter> &filters;
	std::vector<std::string> strings;
	std::string error;
};

//===--------------------------------------------------------------------===//
// Deletion vectors: the kept row ranges of a file, read by its filter query
//===--------------------------------------------------------------------===//
using RowRanges = std::vector<std::pair<int64_t, int64_t>>;

struct DeletionVectorRegistry {
	std::mutex lock;
	std::map<uint64_t, std::shared_ptr<RowRanges>> entries;
	std::atomic<uint64_t> next_id {1};
};

DeletionVectorRegistry &GetRegistry() {
	// leaked: scans of other threads may still use it while the process exits
	static auto registry = new DeletionVectorRegistry();
	return *registry;
}

std::string RegisterRowRanges(std::vector<uint64_t> deleted, uint64_t row_count, std::vector<uint64_t> &ids) {
	std::sort(deleted.begin(), deleted.end());
	auto ranges = std::make_shared<RowRanges>();
	uint64_t start = 0;
	for (auto row : deleted) {
		if (row > start) {
			ranges->emplace_back(static_cast<int64_t>(start), static_cast<int64_t>(row));
		}
		start = std::max(start, row + 1);
	}
	if (start < row_count) {
		ranges->emplace_back(static_cast<int64_t>(start), static_cast<int64_t>(row_count));
	}
	auto &registry = GetRegistry();
	auto id = registry.next_id++;
	{
		std::lock_guard<std::mutex> guard(registry.lock);
		registry.entries[id] = std::move(ranges);
	}
	ids.push_back(id);
	return "SELECT row_start, row_end, NULL::BIT AS bits FROM __delta_deletion_vector(" + std::to_string(id) + ")";
}

void ReleaseRowRanges(const std::vector<uint64_t> &ids) {
	auto &registry = GetRegistry();
	std::lock_guard<std::mutex> guard(registry.lock);
	for (auto id : ids) {
		registry.entries.erase(id);
	}
}

//===--------------------------------------------------------------------===//
// The files of a scan, as the kernel lists them
//===--------------------------------------------------------------------===//
std::string UrlDecode(const std::string &input) {
	std::string result;
	result.reserve(input.size());
	for (idx_t i = 0; i < input.size(); i++) {
		if (input[i] == '%' && i + 2 < input.size() && std::isxdigit(static_cast<unsigned char>(input[i + 1])) &&
		    std::isxdigit(static_cast<unsigned char>(input[i + 2]))) {
			result += static_cast<char>(std::stoi(input.substr(i + 1, 2), nullptr, 16));
			i += 2;
		} else {
			result += input[i];
		}
	}
	return result;
}

bool HasUriScheme(const std::string &path) {
	auto pos = path.find("://");
	if (pos == std::string::npos || pos == 0 || !std::isalpha(static_cast<unsigned char>(path[0]))) {
		return false;
	}
	for (idx_t i = 1; i < pos; i++) {
		auto c = path[i];
		if (!std::isalnum(static_cast<unsigned char>(c)) && c != '+' && c != '-' && c != '.') {
			return false;
		}
	}
	return true;
}

struct ScanFile {
	std::string path;
	std::optional<uint64_t> row_count;
	std::optional<std::string> filter_query;
	std::vector<std::pair<std::string, std::optional<std::string>>> column_values;
	uint64_t file_number = 0;
	//! The field ids of a file without them, by column path, as the lenient policy matched its columns by name
	std::optional<std::vector<std::pair<std::string, int32_t>>> field_ids;
};

//! A kernel scan of a snapshot with a predicate, listing its files batch by batch
class KernelFileLister {
public:
	KernelFileLister(std::shared_ptr<DeltaTable> table_p, const std::vector<DeltaFilter> &filters)
	    : table(std::move(table_p)) {
		PredicateBuilder predicate(filters);
		auto result = ffi::scan(table->snapshot->snapshot, table->engine->engine,
		                        filters.empty() ? nullptr : &predicate, nullptr);
		if (!predicate.error.empty()) {
			if (result.tag == ffi::ExternResult<ffi::SharedScan *>::Tag::Ok) {
				ffi::free_scan(result.ok._0);
			}
			throw IOException("Failed to initialize Scan for Delta table at '" + table->path + "'. Original error: '" +
			                  predicate.error + "'");
		}
		scan = Unpack(result);
		auto root = ffi::scan_table_root(scan, AllocateString);
		root_path = *static_cast<std::string *>(root);
		delete static_cast<std::string *>(root);
		iterator = Unpack(ffi::scan_metadata_iter_init(table->engine->engine, scan));
	}
	~KernelFileLister() {
		if (iterator) {
			ffi::free_scan_metadata_iter(iterator);
		}
		if (scan) {
			ffi::free_scan(scan);
		}
		ReleaseRowRanges(registered);
	}

	//! Lists more files with the calling callback's factory; false when the scan has none left
	bool Next(Factory &callback_factory, std::vector<ScanFile> &out) {
		if (exhausted) {
			return false;
		}
		target = &out;
		factory = &callback_factory;
		auto result = ffi::scan_metadata_next(iterator, this, VisitData);
		target = nullptr;
		factory = nullptr;
		if (!error.empty()) {
			throw IOException(error);
		}
		auto have_more = Unpack(result, "Failed to unpack scan data from kernel");
		if (!have_more) {
			exhausted = true;
		}
		return have_more;
	}

	idx_t files_listed = 0;

private:
	static void VisitData(ffi::NullableCvoid context, ffi::SharedScanMetadata *metadata) {
		auto &lister = *static_cast<KernelFileLister *>(context);
		auto result = ffi::visit_scan_metadata(metadata, lister.table->engine->engine, context, VisitFile);
		if (result.tag == ffi::ExternResult<bool>::Tag::Err) {
			lister.Fail(result.err._0);
		}
		ffi::free_scan_metadata(metadata);
	}

	void Fail(ffi::EngineError *kernel_error) {
		try {
			ThrowKernelError(kernel_error);
		} catch (std::exception &ex) {
			if (error.empty()) {
				error = ex.what();
			}
		}
	}

	static void VisitFile(ffi::NullableCvoid context, ffi::KernelStringSlice path, int64_t, int64_t,
	                      const ffi::Stats *stats, const ffi::CDvInfo *dv_info, const ffi::Expression *transform,
	                      const ffi::CStringMap *) {
		auto &lister = *static_cast<KernelFileLister *>(context);
		try {
			lister.AddFile(FromDeltaString(path), stats, dv_info, transform);
		} catch (std::exception &ex) {
			if (lister.error.empty()) {
				lister.error = ex.what();
			}
		}
	}

	void AddFile(const std::string &sub_path, const ffi::Stats *stats, const ffi::CDvInfo *dv_info,
	             const ffi::Expression *transform) {
		ScanFile file;
		auto full_path = table->path;
		if ((StartsWith(sub_path, "/") && sub_path.find('/', 1) != std::string::npos) || HasUriScheme(sub_path) ||
		    StartsWith(sub_path, "file:/")) {
			full_path = sub_path;
		} else {
			while (!full_path.empty() && full_path.back() == '/') {
				full_path.pop_back();
			}
			full_path += "/" + sub_path;
		}
		file.path = ToDuckDBPath(UrlDecode(full_path));
		file.file_number = files_listed++;
		if (stats) {
			file.row_count = stats->num_records;
		}
		if (dv_info && dv_info->has_vector) {
			auto indexes =
			    Unpack(ffi::row_indexes_from_dv(dv_info->info, table->engine->engine, ToDeltaString(root_path)));
			std::vector<uint64_t> deleted(indexes.ptr, indexes.ptr + indexes.len);
			ffi::free_row_indexes(indexes);
			if (!file.row_count) {
				throw IOException("Delta file '" + file.path + "' has a deletion vector but no record count");
			}
			auto total = *file.row_count;
			std::sort(deleted.begin(), deleted.end());
			deleted.erase(std::unique(deleted.begin(), deleted.end()), deleted.end());
			file.filter_query = RegisterRowRanges(deleted, total, registered);
			file.row_count = total - std::min<uint64_t>(total, deleted.size());
		}
		if (transform) {
			AddPartitionValues(file, transform);
		} else if (!table->partition_columns.empty()) {
			throw IOException("Failed to fetch partitions from delta kernel transform! Transform is empty");
		}
		target->push_back(std::move(file));
	}

	void AddPartitionValues(ScanFile &file, const ffi::Expression *transform) {
		auto expressions = VisitKernelExpression(*factory, transform);
		if (expressions.size() != 1 || expressions[0].kind != "transform") {
			throw IOException(
			    "Failed to fetch partitions from delta kernel transform: Transform is unknown expression");
		}
		auto &columns = table->columns;
		auto mapped = table->mapping_mode != ColumnMappingMode::NONE;
		std::map<idx_t, const KernelExpression *> values;
		for (auto &op : expressions[0].children) {
			idx_t index = 0;
			if (op.kind == "append") {
				index = columns.size();
			} else if (op.kind == "field") {
				bool found = false;
				for (idx_t i = 0; i < columns.size(); i++) {
					auto &kernel_name =
					    mapped && !columns[i].physical_name.empty() ? columns[i].physical_name : columns[i].name;
					if (Lower(kernel_name) == Lower(op.name)) {
						index = op.keep_input ? i + 1 : i;
						found = true;
						break;
					}
				}
				if (!found && op.optional) {
					continue;
				}
				if (!found) {
					throw IOException("Delta kernel transform names column '" + op.name +
					                  "', which is not in the table schema");
				}
			}
			for (idx_t i = 0; i < op.children.size(); i++) {
				values[index + i] = &op.children[i];
			}
		}
		for (auto &partition : table->partition_columns) {
			for (idx_t i = 0; i < columns.size(); i++) {
				if (columns[i].name != partition) {
					continue;
				}
				auto entry = values.find(i);
				std::optional<std::string> text;
				if (entry != values.end() && entry->second->kind == "literal" && !entry->second->literal->IsNull()) {
					text = entry->second->literal->ToText();
				} else if (entry != values.end() && entry->second->kind != "literal" && entry->second->kind != "null") {
					throw NotImplementedException("Unexpected expression for a partition value returned by delta "
					                              "kernel: " +
					                              entry->second->ToString());
				}
				file.column_values.emplace_back(partition, std::move(text));
			}
		}
	}

	std::shared_ptr<DeltaTable> table;
	Factory *factory = nullptr;
	ffi::SharedScan *scan = nullptr;
	ffi::SharedScanMetadataIterator *iterator = nullptr;
	std::string root_path;
	bool exhausted = false;
	std::vector<ScanFile> *target = nullptr;
	std::string error;
	std::vector<uint64_t> registered;
};

//===--------------------------------------------------------------------===//
// The scan function: lists the data files for read_parquet
//===--------------------------------------------------------------------===//
constexpr const char *SCAN_FILE_TYPE = "STRUCT(filename VARCHAR, row_count UBIGINT, filter_query VARCHAR, "
                                       "column_values MAP(VARCHAR, VARCHAR), field_ids MAP(VARCHAR, INTEGER))";
constexpr const char *FILE_NUMBER_COLUMN = "delta_file_number";

struct ScanState {
	explicit ScanState(std::unique_ptr<KernelFileLister> lister) : lister(std::move(lister)) {
	}
	std::unique_ptr<KernelFileLister> lister;
	std::vector<ScanFile> pending;
	idx_t next = 0;
	bool logged = false;
};

void ScanInitGlobal(TableFunction::InitGlobalInput &input) {
	auto &data = input.GetBindData<DeltaScanData>();
	std::vector<DeltaFilter> none;
	auto &filters = data.options.pushdown_filters == "none" ? none : data.filters;
	input.SetGlobalState<ScanState>(std::make_unique<KernelFileLister>(data.table, filters));
}

void LogFilterPushdown(Context &context, const DeltaScanData &data, idx_t files_after) {
	if (data.filters.empty()) {
		return;
	}
	std::string filters;
	for (idx_t i = 0; i < data.filters.size(); i++) {
		filters += (i ? ", " : "") + SQLString(data.filters[i].ToString());
	}
	DeltaLog(context, LogLevel::LOG_INFO, "delta.FilterPushdown",
	         "{'path': " + SQLString(data.table->path) +
	             ", 'type': 'constant', 'filters_before': [], "
	             "'filters_after': [" +
	             filters + "], 'files_before': NULL, 'files_after': " + std::to_string(files_after) + "}");
}

//! An id-mode file without parquet field ids does not conform to the protocol's reader requirements for column
//! mapping. The policy decides between refusing it and matching its columns by name: physical names first, then the
//! logical names DuckDB wrote into id-mode tables before it emitted field ids. A rung has to cover every column in the
//! file, so a file never reads half by name and half as NULL. The footers of a batch are read in one query
void CheckFieldIds(Context &context, const DeltaTable &table, std::vector<ScanFile> &files) {
	std::string paths;
	for (auto &file : files) {
		paths += (paths.empty() ? "" : ", ") + SQLString(file.path);
	}
	auto rows = QueryInTransaction(context, "SELECT file_name, column_id, name, num_children, field_id FROM "
	                                        "parquet_schema([" +
	                                            paths + "]) ORDER BY file_name, column_id");
	std::unordered_map<std::string, std::pair<idx_t, idx_t>> ranges;
	for (idx_t begin = 0; begin < rows.size();) {
		auto name = GetText(rows[begin][0]);
		auto end = begin;
		while (end < rows.size() && GetText(rows[end][0]) == name) {
			end++;
		}
		ranges[name] = {begin, end};
		begin = end;
	}
	for (auto &file : files) {
		auto range = ranges.find(file.path);
		if (range == ranges.end()) {
			throw IOException("Could not read the parquet schema of '" + file.path + "'");
		}
		auto next = range->second.first;
		auto root = BuildFileSchemaNode(rows, range->second.first, range->second.second, next);
		if (AllHaveFieldIds(root)) {
			continue;
		}
		if (!LenientColumnMapping(context)) {
			throw InvalidInputException("File '" + file.path +
			                            "' has no parquet field ids, which the table's column mapping mode 'id' "
			                            "requires. Set delta_column_mapping_policy = 'lenient' to match its columns by "
			                            "name instead");
		}
		bool matched = false;
		for (bool physical : {true, false}) {
			if (!CoveredByNames(root, table.columns, physical)) {
				continue;
			}
			std::vector<std::pair<std::string, int32_t>> field_ids;
			AddStructFieldIds(root, table.columns, "", physical, field_ids);
			file.field_ids = std::move(field_ids);
			DeltaLog(context, LogLevel::LOG_WARNING, "delta.ColumnMapping",
			         "File '" + file.path + "' has no parquet field ids; its columns were matched by " +
			             (physical ? "physical" : "logical") + " name under delta_column_mapping_policy = 'lenient'");
			matched = true;
			break;
		}
		if (!matched) {
			throw InvalidInputException("File '" + file.path +
			                            "' has no parquet field ids, and its column names match neither the physical "
			                            "nor the logical names of the table's schema");
		}
	}
}

void ScanExec(TableFunction::ExecInput &input) {
	auto &data = input.GetBindData<DeltaScanData>();
	auto &state = input.GetGlobalState<ScanState>();
	auto &context = input.GetContext();
	auto &factory = context.GetFactory();
	while (state.next >= state.pending.size()) {
		state.pending.clear();
		state.next = 0;
		auto more = state.lister->Next(factory, state.pending);
		if (!state.pending.empty() && data.table->mapping_mode == ColumnMappingMode::ID) {
			CheckFieldIds(context, *data.table, state.pending);
		}
		if (!more && state.pending.empty()) {
			break;
		}
	}
	auto chunk = input.GetOutputChunk();
	auto files = chunk.GetVector(0);
	auto count = std::min<idx_t>(state.pending.size() - state.next, chunk.GetCapacity());
	if (count == 0 && !state.logged) {
		state.logged = true;
		LogFilterPushdown(context, data, state.lister->files_listed);
	}
	files.SetSize(count);
	auto varchar = factory.ParseType("VARCHAR");
	for (idx_t row = 0; row < count; row++) {
		auto &file = state.pending[state.next++];
		std::vector<std::pair<std::string, Value>> fields;
		fields.emplace_back("filename", Value::Create(factory, varchar_t(file.path)));
		fields.emplace_back("row_count", file.row_count ? Value::Create(factory, static_cast<uint64_t>(*file.row_count))
		                                                : Value::CreateNull(factory, factory.ParseType("UBIGINT")));
		fields.emplace_back("filter_query", file.filter_query ? Value::Create(factory, varchar_t(*file.filter_query))
		                                                      : Value::CreateNull(factory, varchar));
		std::vector<std::pair<Value, Value>> values;
		for (auto &entry : file.column_values) {
			values.emplace_back(Value::Create(factory, varchar_t(entry.first)),
			                    entry.second ? Value::Create(factory, varchar_t(*entry.second))
			                                 : Value::CreateNull(factory, varchar));
		}
		values.emplace_back(Value::Create(factory, varchar_t(FILE_NUMBER_COLUMN)),
		                    Value::Create(factory, varchar_t(std::to_string(file.file_number))));
		fields.emplace_back("column_values", Value::CreateMap(factory, values));
		if (file.field_ids && !file.field_ids->empty()) {
			std::vector<std::pair<Value, Value>> ids;
			for (auto &entry : *file.field_ids) {
				ids.emplace_back(Value::Create(factory, varchar_t(entry.first)), Value::Create(factory, entry.second));
			}
			fields.emplace_back("field_ids", Value::CreateMap(factory, ids));
		} else {
			fields.emplace_back("field_ids", Value::CreateNull(factory, factory.ParseType("MAP(VARCHAR, INTEGER)")));
		}
		files.SetValue(row, Value::CreateStruct(factory, fields));
	}
}

void ScanFilterPushdown(TableFunction::FilterPushdownInput &input) {
	auto &data = input.GetBindData<DeltaScanData>();
	if (data.options.pushdown_filters == "none" || data.options.pushdown_filters == "dynamic_only") {
		return;
	}
	std::vector<DeltaFilter> filters;
	for (idx_t i = 0; i < input.GetFilterCount(); i++) {
		DeltaFilter filter;
		if (ConvertFilter(input.GetFilter(i), input, data, filter)) {
			filters.push_back(std::move(filter));
			// the kernel skips files with it, which EXPLAIN shows as a file filter
			input.Accept(i);
		}
	}
	// the callback runs again with the filters not accepted so far: all of them, as the reader applies them
	if (!filters.empty() || input.GetFilterCount() > 0) {
		data.filters = std::move(filters);
	}
}

Value FileNumberVirtualColumns(Factory &factory) {
	std::vector<std::pair<Value, Value>> entries;
	entries.emplace_back(Value::Create(factory, varchar_t(FILE_NUMBER_COLUMN)),
	                     Value::Create(factory, varchar_t("UBIGINT")));
	return Value::CreateMap(factory, entries);
}

std::string PathArgument(FunctionBindInput &input) {
	auto value = input.GetConstantArgument(0);
	if (value.IsNull()) {
		throw InvalidInputException("The Delta table path cannot be NULL");
	}
	return value.ToText();
}

} // namespace

TableFunction MakeScanFunction(Factory &factory, const std::string &name) {
	auto function = TableFunction::Create(factory);
	function.SetName(name);
	function.SetFileReader("read_parquet", factory.ParseType(SCAN_FILE_TYPE));
	function.SetInitGlobalCallback(ScanInitGlobal);
	function.SetExecCallback(ScanExec);
	function.SetFilterPushdownCallback(ScanFilterPushdown);
	return function;
}

template <class INPUT>
static void BindScanInternal(INPUT &input, std::shared_ptr<DeltaTable> table, const DeltaScanOptions &options) {
	auto &context = input.GetContext();
	auto &factory = context.GetFactory();
	auto mode = table->mapping_mode;
	auto depth = SchemaDepth(table->columns);
	input.SetReaderOption("schema", MakeSchemaMap(factory, table->columns, mode, 0, depth));
	input.SetReaderOption("allow_empty", Value::Create(factory, true));
	input.SetReaderOption("timestamp_as_utc", Value::Create(factory, true));
	// Delta's VARIANT files may lack the parquet VARIANT annotation
	input.SetReaderOption("variant_legacy_encoding", Value::Create(factory, true));
	input.SetReaderOption("virtual_columns", FileNumberVirtualColumns(factory));
	if (options.filename) {
		input.SetReaderOption("filename", options.filename_column.empty()
		                                      ? Value::Create(factory, true)
		                                      : Value::Create(factory, varchar_t(options.filename_column)));
	}
	if (options.file_row_number) {
		input.SetReaderOption("file_row_number", Value::Create(factory, true));
	}
	// the cardinality of the snapshot, from the record counts of its files
	idx_t cardinality = 0;
	bool known = true;
	for (auto &file : ListDataFiles(context, *table)) {
		if (file.num_records) {
			cardinality += *file.num_records - std::min<uint64_t>(*file.num_records, file.deleted_rows);
		} else {
			known = false;
		}
	}
	input.SetCardinality(cardinality, false);
	(void)known;
	DeltaScanData data;
	data.table = std::move(table);
	data.options = options;
	for (auto &column : data.table->columns) {
		data.reader_columns.push_back(column.name);
	}
	input.template SetBindData<DeltaScanData>(std::move(data));
}

void BindScan(TableFunction::BindInput &input, std::shared_ptr<DeltaTable> table, const DeltaScanOptions &options) {
	BindScanInternal(input, std::move(table), options);
}

void BindScan(VirtualTableEntry::ScanBindInput &input, std::shared_ptr<DeltaTable> table,
              const DeltaScanOptions &options) {
	BindScanInternal(input, std::move(table), options);
}

namespace {

struct ListState {
	const DeltaTable *table;
	std::vector<DeltaDataFileInfo> files;
	std::string error;
};

void ListFile(ffi::NullableCvoid context, ffi::KernelStringSlice path, int64_t size, int64_t mod_time,
              const ffi::Stats *stats, const ffi::CDvInfo *dv_info, const ffi::Expression *,
              const ffi::CStringMap *partition_map) {
	auto &state = *static_cast<ListState *>(context);
	try {
		DeltaDataFileInfo file;
		file.path = FromDeltaString(path);
		file.size = size;
		file.modification_time = mod_time;
		if (stats) {
			file.num_records = stats->num_records;
		}
		file.has_deletion_vector = dv_info && dv_info->has_vector;
		if (file.has_deletion_vector && file.num_records) {
			auto cardinality = ffi::cardinality_from_dv(dv_info->info, AllocateError);
			auto deleted = Unpack(cardinality);
			if (deleted.tag == ffi::OptionalValue<uint64_t>::Tag::Some) {
				file.deleted_rows = deleted.some._0;
			}
		}
		for (auto &partition : state.table->partition_columns) {
			std::optional<std::string> text;
			if (partition_map) {
				auto column = state.table->FindColumn(partition);
				auto key =
				    column && state.table->mapping_mode != ColumnMappingMode::NONE ? column->WrittenName() : partition;
				auto value = ffi::get_from_string_map(partition_map, ToDeltaString(key), AllocateString,
				                                      state.table->engine->engine);
				if (value.tag == ffi::ExternResult<ffi::NullableCvoid>::Tag::Err) {
					ThrowKernelError(value.err._0);
				}
				if (value.ok._0) {
					auto owned = std::unique_ptr<std::string>(static_cast<std::string *>(value.ok._0));
					text = *owned;
				}
			}
			file.partition_values.emplace_back(partition, std::move(text));
		}
		state.files.push_back(std::move(file));
	} catch (std::exception &ex) {
		if (state.error.empty()) {
			state.error = ex.what();
		}
	}
}

void ListMetadata(ffi::NullableCvoid context, ffi::SharedScanMetadata *metadata) {
	auto &state = *static_cast<ListState *>(context);
	auto result = ffi::visit_scan_metadata(metadata, state.table->engine->engine, context, ListFile);
	if (result.tag == ffi::ExternResult<bool>::Tag::Err) {
		try {
			ThrowKernelError(result.err._0);
		} catch (std::exception &ex) {
			if (state.error.empty()) {
				state.error = ex.what();
			}
		}
	}
	ffi::free_scan_metadata(metadata);
}

} // namespace

std::vector<DeltaDataFileInfo> ListDataFiles(Context &context, const DeltaTable &table) {
	ListState state {&table, {}, {}};
	auto scan = Unpack(ffi::scan(table.snapshot->snapshot, table.engine->engine, nullptr, nullptr));
	auto iterator_result = ffi::scan_metadata_iter_init(table.engine->engine, scan);
	if (iterator_result.tag == ffi::ExternResult<ffi::SharedScanMetadataIterator *>::Tag::Err) {
		ffi::free_scan(scan);
		ThrowKernelError(iterator_result.err._0);
	}
	auto iterator = iterator_result.ok._0;
	std::string error;
	while (true) {
		auto result = ffi::scan_metadata_next(iterator, &state, ListMetadata);
		if (result.tag == ffi::ExternResult<bool>::Tag::Err) {
			try {
				ThrowKernelError(result.err._0, "Failed to list the files of the Delta table");
			} catch (std::exception &ex) {
				error = ex.what();
			}
			break;
		}
		if (!state.error.empty() || !result.ok._0) {
			break;
		}
	}
	ffi::free_scan_metadata_iter(iterator);
	ffi::free_scan(scan);
	if (error.empty()) {
		error = state.error;
	}
	if (!error.empty()) {
		throw IOException(error);
	}
	(void)context;
	return std::move(state.files);
}

//===--------------------------------------------------------------------===//
// delta_scan
//===--------------------------------------------------------------------===//
namespace {

DeltaScanOptions ScanOptions(FunctionBindInput &input, SnapshotOptions &snapshot) {
	DeltaScanOptions options;
	for (idx_t i = 1; i < input.GetArgCount(); i++) {
		auto name = Lower(input.GetArgName(i));
		if (name.empty()) {
			continue;
		}
		auto value = input.GetConstantArgument(i);
		if (name == "pushdown_partition_info") {
			options.pushdown_partition_info = value.IsNull() || value.Get<bool>();
		} else if (name == "pushdown_filters") {
			auto mode = Lower(GetText(value));
			if (mode != "none" && mode != "all" && mode != "constant_only" && mode != "dynamic_only") {
				throw InvalidInputException("Unknown Filter pushdown mode: " + GetText(value));
			}
			options.pushdown_filters = mode;
		} else if (name == "version") {
			if (!value.IsNull()) {
				snapshot.time_travel.version = value.Get<uint64_t>();
			}
		} else if (name == "timestamp") {
			if (!value.IsNull()) {
				snapshot.time_travel.timestamp_ms = value.Get<timestamp_tz_t>().micros / 1000;
			}
		} else if (name == "log_tail") {
			if (!value.IsNull()) {
				snapshot.log_tail = std::move(value);
			}
		} else if (name == "max_catalog_version") {
			if (!value.IsNull()) {
				snapshot.max_catalog_version = value.Get<int64_t>();
			}
		} else if (name == "filename") {
			if (value.IsNull()) {
				continue;
			}
			if (value.GetLogicalType().GetTypeId() == LogicalTypeId::BOOLEAN) {
				options.filename = value.Get<bool>();
			} else {
				options.filename = true;
				options.filename_column = value.ToText();
			}
		} else if (name == "file_row_number") {
			options.file_row_number = !value.IsNull() && value.Get<bool>();
		}
	}
	if (snapshot.time_travel.version && snapshot.time_travel.timestamp_ms) {
		throw InvalidInputException("delta_scan: 'version' and 'timestamp' are mutually exclusive");
	}
	return options;
}

void DeltaScanBind(TableFunction::BindInput &input) {
	auto &context = input.GetContext();
	SnapshotOptions snapshot;
	auto options = ScanOptions(input, snapshot);
	auto table = LoadTable(context, PathArgument(input), snapshot);
	BindScan(input, std::move(table), options);
}

struct DeletionVectorData {
	std::shared_ptr<RowRanges> ranges;
};

struct DeletionVectorState {
	idx_t next = 0;
};

void DeletionVectorBind(TableFunction::BindInput &input) {
	auto id = input.GetConstantArgument(0);
	if (id.IsNull()) {
		throw InvalidInputException("__delta_deletion_vector takes the id of a deletion vector");
	}
	DeletionVectorData data;
	{
		auto &registry = GetRegistry();
		std::lock_guard<std::mutex> guard(registry.lock);
		auto entry = registry.entries.find(id.Get<uint64_t>());
		if (entry == registry.entries.end()) {
			throw InvalidInputException("__delta_deletion_vector: the deletion vector of a scan that has ended");
		}
		data.ranges = entry->second;
	}
	input.SetBindData<DeletionVectorData>(std::move(data));
	auto &factory = input.GetContext().GetFactory();
	input.AddResultColumn("row_start", factory.ParseType("BIGINT"));
	input.AddResultColumn("row_end", factory.ParseType("BIGINT"));
}

void DeletionVectorInit(TableFunction::InitGlobalInput &input) {
	input.SetGlobalState<DeletionVectorState>();
}

void DeletionVectorExec(TableFunction::ExecInput &input) {
	auto &data = input.GetBindData<DeletionVectorData>();
	auto &state = input.GetGlobalState<DeletionVectorState>();
	auto chunk = input.GetOutputChunk();
	auto starts = chunk.GetVector(0);
	auto ends = chunk.GetVector(1);
	auto &ranges = *data.ranges;
	auto count = std::min<idx_t>(ranges.size() - state.next, chunk.GetCapacity());
	auto start_data = starts.GetDataMutable<int64_t>();
	auto end_data = ends.GetDataMutable<int64_t>();
	for (idx_t i = 0; i < count; i++) {
		start_data[i] = ranges[state.next].first;
		end_data[i] = ranges[state.next].second;
		state.next++;
	}
	starts.SetSize(count);
	ends.SetSize(count);
}

} // namespace

void RegisterScanFunctions(Extension &extension, Factory &factory) {
	auto scan = MakeScanFunction(factory, "delta_scan");
	scan.WithSignature([&](FunctionSignature &signature) {
		signature.AddParameter(factory.ParseType("VARCHAR"));
		signature.AddTypedKwarg("options", "pushdown_partition_info", factory.ParseType("BOOLEAN"));
		signature.AddTypedKwarg("options", "pushdown_filters", factory.ParseType("VARCHAR"));
		signature.AddTypedKwarg("options", "version", factory.ParseType("UBIGINT"));
		signature.AddTypedKwarg("options", "timestamp", factory.ParseType("TIMESTAMP WITH TIME ZONE"));
		signature.AddTypedKwarg(
		    "options", "log_tail",
		    factory.ParseType("STRUCT(file_name VARCHAR, \"timestamp\" BIGINT, file_size UBIGINT)[]"));
		signature.AddTypedKwarg("options", "max_catalog_version", factory.ParseType("BIGINT"));
		signature.AddTypedKwarg("options", "filename", factory.CreateType(LogicalTypeId::ANY));
		signature.AddTypedKwarg("options", "file_row_number", factory.ParseType("BOOLEAN"));
	});
	scan.SetBindCallback(DeltaScanBind);
	extension.Register(scan);

	auto deletion_vector = TableFunction::Create(factory);
	deletion_vector.SetName("__delta_deletion_vector");
	deletion_vector.WithSignature(
	    [&](FunctionSignature &signature) { signature.AddParameter(factory.ParseType("UBIGINT")); });
	deletion_vector.SetBindCallback(DeletionVectorBind);
	deletion_vector.SetInitGlobalCallback(DeletionVectorInit);
	deletion_vector.SetExecCallback(DeletionVectorExec);
	extension.Register(deletion_vector);
}

} // namespace delta_v2
