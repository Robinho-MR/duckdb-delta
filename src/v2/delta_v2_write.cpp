#include "delta_v2.hpp"

#include <algorithm>
#include <atomic>
#include <cstring>
#include <functional>
#include <set>

namespace delta_v2 {

namespace {

constexpr const char *FIELD_ID_KEY = "__duckdb_field_id";
constexpr idx_t MAX_DECIMAL_PRECISION = 38;

bool AnyMapped(const std::vector<DeltaColumn> &columns) {
	for (auto &column : columns) {
		if (!column.physical_name.empty() || column.field_id || AnyMapped(column.children)) {
			return true;
		}
	}
	return false;
}

//! Whether a column or a field below it is renamed in the files
bool AnyRenamed(const DeltaColumn &column) {
	for (auto &child : column.children) {
		if ((column.nested == "STRUCT" && child.WrittenName() != child.name) || AnyRenamed(child)) {
			return true;
		}
	}
	return false;
}

bool Holds(const DeltaColumn &column, const std::function<bool(const DeltaColumn &)> &predicate) {
	if (predicate(column)) {
		return true;
	}
	for (auto &child : column.children) {
		if (Holds(child, predicate)) {
			return true;
		}
	}
	return false;
}

//! The SQL expression that turns a value of the logical type into the written type: struct fields under their
//! physical names
std::string RenameExpression(const DeltaColumn &column, const std::string &ref, idx_t depth) {
	if (!AnyRenamed(column)) {
		return ref;
	}
	if (column.nested == "STRUCT") {
		std::string fields;
		for (auto &child : column.children) {
			fields += (fields.empty() ? "" : ", ") + SQLIdentifier(child.WrittenName()) +
			          " := " + RenameExpression(child, "(" + ref + ")." + SQLIdentifier(child.name), depth + 1);
		}
		return "CASE WHEN (" + ref + ") IS NULL THEN NULL ELSE struct_pack(" + fields + ") END";
	}
	auto element = "__delta_e" + std::to_string(depth);
	if (column.nested == "LIST") {
		return "list_transform(" + ref + ", lambda " + element + ": " +
		       RenameExpression(column.children[0], element, depth + 1) + ")";
	}
	if (column.nested == "MAP") {
		return "map_from_entries(list_transform(map_entries(" + ref + "), lambda " + element +
		       ": {'key': " + RenameExpression(column.children[0], element + ".key", depth + 1) +
		       ", 'value': " + RenameExpression(column.children[1], element + ".value", depth + 1) + "}))";
	}
	return ref;
}

//! The `field_ids` entry of a column: the id alone for a leaf, else `__duckdb_field_id` beside its fields
std::optional<Value> FieldIdTree(Factory &factory, const DeltaColumn &column) {
	std::optional<Value> id;
	if (column.field_id && !column.field_id_derived) {
		id = Value::Create(factory, *column.field_id);
	}
	std::vector<std::pair<std::string, Value>> children;
	auto add_child = [&](const std::string &name, const DeltaColumn &child) {
		auto tree = FieldIdTree(factory, child);
		if (tree) {
			children.emplace_back(name, std::move(*tree));
		}
	};
	if (column.nested == "STRUCT") {
		for (auto &child : column.children) {
			add_child(child.WrittenName(), child);
		}
	} else if (column.nested == "LIST") {
		add_child("element", column.children[0]);
	} else if (column.nested == "MAP") {
		add_child("key", column.children[0]);
		add_child("value", column.children[1]);
	}
	if (children.empty()) {
		return id;
	}
	if (id) {
		children.insert(children.begin(), std::make_pair(std::string(FIELD_ID_KEY), std::move(*id)));
	}
	return Value::CreateStruct(factory, children);
}

void CheckFieldIdKey(const DeltaColumn &column, const DeltaColumn &root) {
	for (auto &child : column.children) {
		if (column.nested == "STRUCT" && Lower(child.WrittenName()) == FIELD_ID_KEY) {
			throw NotImplementedException("Delta column \"" + root.name + "\" has a field written as \"" +
			                              child.WrittenName() +
			                              "\", a name DuckDB's parquet writer reserves for field ids; writing to "
			                              "this table is not supported");
		}
		CheckFieldIdKey(child, root);
	}
}

std::string EncodePathAsUri(const std::string &path) {
	static const char *HEX_DIGIT = "0123456789ABCDEF";
	std::string result;
	for (auto c : path) {
		if (std::isalnum(static_cast<unsigned char>(c)) || c == '_' || c == '-' || c == '~' || c == '.' || c == '/' ||
		    c == '=') {
			result += c;
		} else {
			result += '%';
			result += HEX_DIGIT[static_cast<unsigned char>(c) >> 4];
			result += HEX_DIGIT[static_cast<unsigned char>(c) & 15];
		}
	}
	return result;
}

//! The components of a quoted column path, e.g. `"s"."a"`
std::vector<std::string> ParseQuotedPath(const std::string &text) {
	std::vector<std::string> result;
	idx_t pos = 0;
	while (pos < text.size()) {
		std::string part;
		if (text[pos] == '"') {
			pos++;
			while (pos < text.size()) {
				if (text[pos] == '"') {
					if (pos + 1 < text.size() && text[pos + 1] == '"') {
						part += '"';
						pos += 2;
						continue;
					}
					pos++;
					break;
				}
				part += text[pos++];
			}
		} else {
			while (pos < text.size() && text[pos] != '.') {
				part += text[pos++];
			}
		}
		result.push_back(std::move(part));
		if (pos < text.size() && text[pos] == '.') {
			pos++;
		}
	}
	return result;
}

std::string StripSlashes(std::string path) {
	while (path.size() > 1 && path.back() == '/') {
		path.pop_back();
	}
	return path;
}

std::string RootDirectory(const WriteTarget &target) {
	return StripSlashes(ToDuckDBPath(target.path));
}

const DeltaColumn *FindWrittenColumn(const WriteTarget &target, const std::string &written_name) {
	for (auto &column : target.columns) {
		if (column.WrittenName() == written_name) {
			return &column;
		}
	}
	return nullptr;
}

//! The field a written path names below `column`, collecting the logical names; null when it passes a list or map
const DeltaColumn *ResolveStatsPath(const DeltaColumn &column, const std::vector<std::string> &path,
                                    std::vector<std::string> &logical, bool &all_required) {
	const DeltaColumn *current = &column;
	logical.push_back(column.name);
	all_required = !column.nullable;
	for (idx_t i = 1; i < path.size(); i++) {
		if (current->nested != "STRUCT") {
			return nullptr;
		}
		const DeltaColumn *next = nullptr;
		for (auto &child : current->children) {
			if (child.WrittenName() == path[i]) {
				next = &child;
				break;
			}
		}
		if (!next) {
			return nullptr;
		}
		logical.push_back(next->name);
		all_required = all_required && !next->nullable;
		current = next;
	}
	return current;
}

void CheckPartitionYear(const std::string &column, const std::string &value, const char *kind, bool finite,
                        int64_t year, bool in_utc) {
	if (!finite) {
		throw InvalidInputException("Delta partition column '" + column + "' cannot hold the value '" + value +
		                            "': a Delta " + kind + " partition value must be finite");
	}
	if (year < 1 || year > 9999) {
		throw InvalidInputException("Delta partition column '" + column + "' cannot hold the value '" + value +
		                            "': a Delta " + kind + " partition value must lie in the years 0001 to 9999" +
		                            (in_utc ? " (UTC)" : ""));
	}
}

bool IsInfinite(const std::string &value) {
	auto lower = Lower(value);
	return lower.find("infinity") != std::string::npos;
}

//! The text of a partition value as the log takes it
std::string PartitionValueText(const DeltaColumn &column, const std::string &value) {
	if (column.type == "TIMESTAMP WITH TIME ZONE") {
		if (IsInfinite(value)) {
			CheckPartitionYear(column.name, value, "timestamp", false, 0, true);
		}
		// the value is in the session's time zone, where an instant of the year 1 may fall in 1 BC: DuckDB writes the
		// era after the date, ParseTimestamp reads it at the end
		auto text = value;
		auto era = text.find(" (BC)");
		if (era != std::string::npos) {
			text = text.erase(era, 5) + " (BC)";
		}
		int64_t micros = 0;
		bool has_offset = false;
		if (!ParseTimestamp(text, micros, has_offset)) {
			throw InternalException("Delta partition column '" + column.name +
			                        "': cannot read back the partition value '" + value + "'");
		}
		auto civil = ToCivil(micros);
		CheckPartitionYear(column.name, value, "timestamp", true, civil.year, true);
		char buffer[64];
		snprintf(buffer, sizeof(buffer), "%04d-%02d-%02dT%02d:%02d:%02d.%06dZ", static_cast<int>(civil.year),
		         static_cast<int>(civil.month), static_cast<int>(civil.day), static_cast<int>(civil.hour),
		         static_cast<int>(civil.minute), static_cast<int>(civil.second), static_cast<int>(civil.micros));
		return buffer;
	}
	if (column.type == "DATE" || column.type == "TIMESTAMP") {
		auto kind = column.type == "DATE" ? "date" : "timestamp_ntz";
		if (IsInfinite(value)) {
			CheckPartitionYear(column.name, value, kind, false, 0, false);
		}
		int64_t micros = 0;
		bool has_offset = false;
		bool bc = value.find("(BC)") != std::string::npos;
		if (bc || !ParseTimestamp(value, micros, has_offset)) {
			CheckPartitionYear(column.name, value, kind, true, 0, false);
		}
		CheckPartitionYear(column.name, value, kind, true, ToCivil(micros).year, false);
	}
	return value;
}

//===--------------------------------------------------------------------===//
// The stats of the add actions
//===--------------------------------------------------------------------===//
struct StatsNode {
	std::string type;
	std::map<std::string, StatsNode> children;
	std::vector<std::string> order;
};

void AddStatsPath(StatsNode &root, const std::vector<std::string> &path, const std::string &type) {
	StatsNode *node = &root;
	for (auto &part : path) {
		if (!node->children.count(part)) {
			node->order.push_back(part);
		}
		node = &node->children[part];
	}
	node->type = type;
}

std::string StatsStruct(const StatsNode &node, const std::vector<std::string> &prefix,
                        const std::function<std::string(const std::vector<std::string> &, const std::string &)> &leaf) {
	std::string result = "{";
	for (idx_t i = 0; i < node.order.size(); i++) {
		auto &name = node.order[i];
		auto &child = node.children.at(name);
		auto path = prefix;
		path.push_back(name);
		result += (i ? ", " : "") + SQLString(name) + ": " +
		          (child.children.empty() ? leaf(path, child.type) : StatsStruct(child, path, leaf));
	}
	return result + "}";
}

} // namespace

//===--------------------------------------------------------------------===//
// Planning
//===--------------------------------------------------------------------===//
WriteTarget MakeWriteTarget(const DeltaTable &table, const std::string &name) {
	WriteTarget target;
	target.path = table.path;
	target.table_name = name;
	target.columns = table.columns;
	target.mapped = table.mapping_mode != ColumnMappingMode::NONE && AnyMapped(table.columns);
	target.partition_columns = table.partition_columns;
	auto shredding = table.properties.find("delta.enableVariantShredding");
	target.variant_shredding = shredding != table.properties.end() && Lower(shredding->second) == "true";
	target.width_bounds = table.GetStringWidthBounds();
	return target;
}

void CheckInsertable(const DeltaTable &table, const std::string &name, bool catalog_commits) {
	if (table.catalog_managed && !catalog_commits) {
		throw InvalidInputException(
		    "Table at '" + table.path +
		    "' is a catalog-managed Delta table: writing to it directly from storage would bypass the catalog that "
		    "orders its commits. Attach the catalog that owns it instead (e.g. ATTACH '<catalog>' AS <name> (TYPE "
		    "unity_catalog)) and write through that catalog. max_catalog_version pins a snapshot to read from and "
		    "does not permit writes.");
	}
	if (table.HasWriterFeature("allowColumnDefaults")) {
		throw NotImplementedException("Delta table \"" + name +
		                              "\" uses the 'allowColumnDefaults' writer feature (column DEFAULT values), "
		                              "which duckdb-delta cannot write yet. Refusing the write rather than "
		                              "committing NULL where the table's default belongs.");
	}
	for (auto &column : table.columns) {
		if (Holds(column, [](const DeltaColumn &c) { return c.nested == "LIST" && !c.nullable; })) {
			throw NotImplementedException("Inserting into a table with null constraints in arrays is not supported");
		}
	}
	for (auto &column : table.columns) {
		if (column.type != "VARIANT" && Holds(column, [](const DeltaColumn &c) { return c.type == "VARIANT"; })) {
			throw NotImplementedException("Delta INSERT does not support column '" + column.name +
			                              "' with a VARIANT nested in a " + column.nested +
			                              " yet; only top-level VARIANT columns can be written");
		}
		if (Holds(column, [](const DeltaColumn &c) { return IsDeltaIntervalType(c.type); })) {
			throw NotImplementedException("Delta INSERT does not support column \"" + column.name + "\" of type " +
			                              column.type + " yet: writing Delta intervals is not implemented");
		}
	}
	for (auto &partition : table.partition_columns) {
		auto column = table.FindColumn(partition);
		if (column && column->type == "BLOB") {
			throw NotImplementedException(
			    "Delta INSERT does not support partitioning on column '" + partition +
			    "' of type BLOB: Delta stores partition values as text, which cannot hold arbitrary bytes. Partition "
			    "on another column, or on a VARCHAR column holding a text form of it, e.g. hex(" +
			    partition + ").");
		}
	}
}

//! The conditions under which a NOT NULL field below a nullable struct is violated: its parents are set and it is not.
//! A field whose parents are all NOT NULL is checked on the written null counts instead
void CollectNestedNotNull(const DeltaColumn &column, const std::string &ref, const std::string &parents_set,
                          bool parents_required, const std::string &name,
                          std::vector<std::pair<std::string, std::string>> &result) {
	if (column.nested != "STRUCT") {
		return;
	}
	auto set = parents_set + (parents_set.empty() ? "" : " AND ") + ref + " IS NOT NULL";
	auto required = parents_required && !column.nullable;
	for (auto &child : column.children) {
		auto child_ref = ref + "." + SQLIdentifier(child.name);
		auto child_name = name + "." + child.name;
		if (!child.nullable && !required) {
			result.emplace_back(set + " AND " + child_ref + " IS NULL", child_name);
		}
		CollectNestedNotNull(child, child_ref, set, required, child_name, result);
	}
}

//! Declares the parquet write of the target on `input`: an insert's write stage, or the COPY of a Delta COPY TO
template <class INPUT>
void PlanWriteStage(INPUT &input, Factory &factory, const WriteTarget &target) {
	auto partitioned = !target.partition_columns.empty();
	input.WriteFiles("parquet", RootDirectory(target));
	if (!partitioned) {
		input.SetWriteOption("PER_THREAD_OUTPUT", Value::Create(factory, true));
	}
	// The files of a hashed partition directory are named as the original names them
	auto hashed_directories = partitioned && target.mapped;
	input.SetWriteOption("FILENAME_PATTERN",
	                     Value::Create(factory, varchar_t(hashed_directories ? "duckdb_{uuidv7}" : "duckdb-{uuidv7}")));
	input.SetWriteOption("OVERWRITE_OR_IGNORE", Value::Create(factory, true));
	if (target.mapped) {
		std::vector<std::pair<std::string, Value>> field_ids;
		for (auto &column : target.columns) {
			CheckFieldIdKey(column, column);
			auto tree = FieldIdTree(factory, column);
			if (tree) {
				field_ids.emplace_back(column.WrittenName(), std::move(*tree));
			}
		}
		if (!field_ids.empty()) {
			input.SetWriteOption("FIELD_IDS", Value::CreateStruct(factory, field_ids));
		}
	}
	if (!target.variant_shredding) {
		std::vector<std::pair<std::string, Value>> shredding;
		for (auto &column : target.columns) {
			if (column.type == "VARIANT") {
				shredding.emplace_back(column.WrittenName(), Value::Create(factory, varchar_t("NULL")));
			}
		}
		if (!shredding.empty()) {
			input.SetWriteOption("SHREDDING", Value::CreateStruct(factory, shredding));
		}
	}
	std::vector<std::vector<std::pair<std::string, std::string>>> not_null_checks(target.columns.size());
	bool rewrite = target.mapped || !target.width_bounds.empty();
	for (idx_t i = 0; i < target.columns.size(); i++) {
		auto &column = target.columns[i];
		CollectNestedNotNull(column, SQLIdentifier(column.name), "", true, target.table_name + "." + column.name,
		                     not_null_checks[i]);
		rewrite = rewrite || !not_null_checks[i].empty();
	}
	for (auto &column : target.columns) {
		std::string declared;
		if (!column.char_varchar_type.empty() && column.type != "VARCHAR") {
			declared = "declares the width " + column.char_varchar_type + " on a nested field";
		} else if (!column.char_varchar_type.empty() || column.children.empty()) {
			continue;
		} else if (Holds(column, [](const DeltaColumn &c) { return !c.char_varchar_type.empty(); })) {
			declared = "has a nested field declaring a CHAR/VARCHAR width";
		} else {
			continue;
		}
		throw NotImplementedException("Delta column \"" + column.name + "\" " + declared +
		                              ", which duckdb-delta cannot enforce on write yet. Refusing the write rather "
		                              "than committing values Spark would reject.");
	}
	if (rewrite) {
		for (idx_t column_idx = 0; column_idx < target.columns.size(); column_idx++) {
			auto &column = target.columns[column_idx];
			auto ref = SQLIdentifier(column.name);
			auto expression = RenameExpression(column, ref, 0);
			if (expression != ref) {
				expression = "CAST(" + expression + " AS " + WrittenType(column) + ")";
			}
			for (auto &bound : target.width_bounds) {
				if (bound.path[0] != column.name) {
					continue;
				}
				auto declared = column.char_varchar_type.empty() ? std::string(bound.is_char ? "char(" : "varchar(") +
				                                                       std::to_string(bound.width) + ")"
				                                                 : column.char_varchar_type;
				expression = "CASE WHEN length(" + ref + ") > " + std::to_string(bound.width) +
				             " THEN error('Delta column \"' || " + SQLString(column.name) + " || '\" is declared as " +
				             declared + ", but the value being written is ' || length(" + ref +
				             ") || ' characters long. Delta records this width as __CHAR_VARCHAR_TYPE_STRING field "
				             "metadata; writing a longer value produces a table that Spark rejects.') ELSE " +
				             expression + " END";
			}
			for (auto &check : not_null_checks[column_idx]) {
				expression = "CASE WHEN " + check.first + " THEN error(" +
				             SQLString("NOT NULL constraint failed: " + check.second) + ") ELSE " + expression + " END";
			}
			input.AddWriteColumn(column.WrittenName(), expression);
		}
	}
	if (partitioned) {
		std::string partition_hash;
		for (auto &partition : target.partition_columns) {
			auto column = FindWrittenColumn(target, partition);
			const DeltaColumn *logical = nullptr;
			for (auto &candidate : target.columns) {
				if (candidate.name == partition) {
					logical = &candidate;
				}
			}
			auto name = logical ? logical->WrittenName() : (column ? column->WrittenName() : partition);
			input.SetWriteOption("PARTITION_BY", Value::Create(factory, varchar_t(name)));
			// NULL and the text 'NULL' hash apart
			auto ref = SQLIdentifier(name);
			partition_hash +=
			    " || chr(31) || CASE WHEN " + ref + " IS NULL THEN 'N' ELSE 'V' || CAST(" + ref + " AS VARCHAR) END";
		}
		input.SetWriteOption("WRITE_PARTITION_COLUMNS", Value::Create(factory, target.write_partition_columns));
		if (hashed_directories) {
			// Hive directories would carry the physical names, long and meaningless to a reader of the path. The log
			// holds the partition values either way, so each partition gets `part-` and 16 hex digits of a hash of its
			// values, and keeps that directory across writes
			input.SetWriteOption("PARTITION_PATH", Value::Create(factory, varchar_t("'part-' || substring(md5(''" +
			                                                                        partition_hash + "), 1, 16)")));
		}
	}
}

void PlanDeltaWrite(ModifyPlanInput &input, const WriteTarget &target) {
	PlanWriteStage(input, input.GetContext().GetFactory(), target);
}

//===--------------------------------------------------------------------===//
// The written files
//===--------------------------------------------------------------------===//
void RemoveWrittenFiles(Context &context, const std::vector<std::string> &files, const WriteTarget &target) {
	auto fs = context.GetFileSystem();
	auto root = RootDirectory(target);
	std::set<std::string> directories;
	for (auto &file : files) {
		try {
			fs.Remove(file);
		} catch (std::exception &) {
		}
		auto slash = file.find_last_of('/');
		if (slash != std::string::npos && slash > 0) {
			auto directory = file.substr(0, slash);
			if (StripSlashes(directory) != root) {
				directories.insert(directory);
			}
		}
	}
	for (auto &directory : directories) {
		// Only while empty: a file another writer added keeps the directory
		try {
			fs.RemoveDirectoryIfEmpty(directory);
		} catch (std::exception &) {
		}
	}
}

std::vector<DeltaAddedFile> CollectWrittenFiles(VirtualTableModification::SinkInput &input, const WriteTarget &target) {
	auto files = input.GetWrittenFiles();
	auto chunk = input.GetChunk();
	std::vector<Value> partition_maps;
	if (chunk.GetVectorCount() > 5) {
		auto partition_vector = chunk.GetVector(5);
		for (idx_t row = 0; row < files.size(); row++) {
			partition_maps.push_back(partition_vector.GetValue(row));
		}
	}
	return CollectWrittenFiles(input.GetContext(), files, partition_maps, target);
}

std::vector<DeltaAddedFile> CollectWrittenFiles(Context &context,
                                                const std::vector<VirtualTableModification::WrittenFile> &files,
                                                const std::vector<Value> &partition_maps, const WriteTarget &target) {
	auto root = RootDirectory(target);
	std::vector<DeltaAddedFile> result;
	for (idx_t row = 0; row < files.size(); row++) {
		auto &file = files[row];
		if (file.row_count == 0) {
			// a write of no rows still leaves a file, which the table does not need
			context.GetFileSystem().Remove(file.path);
			continue;
		}
		DeltaAddedFile added;
		added.full_path = file.path;
		auto relative = file.path;
		if (StartsWith(relative, root)) {
			relative = relative.substr(root.size());
		}
		while (!relative.empty() && relative[0] == '/') {
			relative = relative.substr(1);
		}
		added.path = EncodePathAsUri(relative);
		added.row_count = file.row_count;
		added.size = static_cast<int64_t>(file.file_size);
		auto metadata = context.GetFileSystem().Stat(file.path);
		if (metadata && metadata->GetLastModified()) {
			added.modification_time = metadata->GetLastModified()->micros / 1000;
		}
		for (auto &entry : file.column_statistics) {
			auto path = ParseQuotedPath(entry.first);
			if (path.empty()) {
				continue;
			}
			auto column = FindWrittenColumn(target, path[0]);
			if (!column) {
				throw InternalException("Column " + entry.first + " not found in table " + target.table_name);
			}
			std::vector<std::string> logical;
			bool all_required = false;
			auto field = ResolveStatsPath(*column, path, logical, all_required);
			auto null_count = entry.second.find("null_count");
			if (field && all_required && null_count != entry.second.end() && null_count->second != "0") {
				std::string joined;
				for (auto &part : logical) {
					joined += (joined.empty() ? "" : ".") + part;
				}
				throw Exception(DUCKDB_V2_ERROR_DATABASE_CONSTRAINT,
				                "NOT NULL constraint failed: " + target.table_name + "." + joined);
			}
			if (!field || !field->children.empty() || !field->nested.empty() || field->type == "VARIANT") {
				continue;
			}
			std::map<std::string, std::string> stats;
			for (auto &stat : entry.second) {
				if (stat.first == "min" || stat.first == "max" || stat.first == "null_count") {
					stats.emplace(stat.first, stat.second);
				}
			}
			stats.emplace("__type", field->type);
			added.statistics.emplace_back(std::move(path), std::move(stats));
		}
		if (row < partition_maps.size() && !target.partition_columns.empty()) {
			auto &map = partition_maps[row];
			for (idx_t i = 0; !map.IsNull() && i + 1 < map.GetChildCount(); i += 2) {
				auto key = map.GetChild(i).ToText();
				auto value = map.GetChild(i + 1);
				std::optional<std::string> text;
				if (!value.IsNull()) {
					auto column = FindWrittenColumn(target, key);
					if (!column) {
						throw InternalException("Partition column " + key + " not found in table " + target.table_name);
					}
					text = PartitionValueText(*column, value.ToText());
				}
				added.partition_values.emplace_back(key, std::move(text));
			}
		}
		result.push_back(std::move(added));
	}
	return result;
}

std::vector<ffi::ExclusiveEngineData *> MakeAddFilesData(Context &context, const WriteTarget &target,
                                                         const std::vector<DeltaAddedFile> &files) {
	std::vector<ffi::ExclusiveEngineData *> result;
	if (files.empty()) {
		return result;
	}
	StatsNode tree;
	for (auto &file : files) {
		for (auto &stat : file.statistics) {
			AddStatsPath(tree, stat.first, stat.second.at("__type"));
		}
	}
	std::string sql = "SELECT * FROM (VALUES ";
	for (idx_t i = 0; i < files.size(); i++) {
		auto &file = files[i];
		std::map<std::vector<std::string>, const std::map<std::string, std::string> *> by_path;
		for (auto &stat : file.statistics) {
			by_path[stat.first] = &stat.second;
		}
		auto lookup = [&](const std::vector<std::string> &path, const char *name) -> std::optional<std::string> {
			auto entry = by_path.find(path);
			if (entry == by_path.end()) {
				return std::nullopt;
			}
			auto value = entry->second->find(name);
			if (value == entry->second->end()) {
				return std::nullopt;
			}
			return value->second;
		};
		std::string partition_values = "MAP {";
		for (idx_t p = 0; p < file.partition_values.size(); p++) {
			auto &value = file.partition_values[p];
			partition_values += (p ? ", " : "") + SQLString(value.first) + ": " +
			                    (value.second ? SQLString(*value.second) : std::string("NULL::VARCHAR"));
		}
		partition_values += "}::MAP(VARCHAR, VARCHAR)";
		std::string stats = "{'numRecords': " + std::to_string(file.row_count) + "::BIGINT";
		if (!tree.order.empty()) {
			stats += ", 'nullCount': " +
			         StatsStruct(tree, {}, [&](const std::vector<std::string> &path, const std::string &) {
				         auto count = lookup(path, "null_count");
				         return count ? *count + "::BIGINT" : std::string("NULL::BIGINT");
			         });
			for (auto name : {"min", "max"}) {
				stats += std::string(", '") + (std::string(name) == "min" ? "minValues" : "maxValues") + "': " +
				         StatsStruct(tree, {}, [&](const std::vector<std::string> &path, const std::string &type) {
					         auto value = lookup(path, name);
					         return value ? "CAST(" + SQLString(*value) + " AS " + type + ")" : "NULL::" + type;
				         });
			}
		}
		stats += ", 'tightBounds': true}";
		sql += std::string(i ? ", " : "") + "(" + SQLString(file.path) + "::VARCHAR, " + partition_values + ", " +
		       std::to_string(file.size) + "::BIGINT, " + std::to_string(file.modification_time) + "::BIGINT, " +
		       stats + ")";
	}
	sql += ") t(path, \"partitionValues\", size, \"modificationTime\", stats)";
	auto connection = context.ConnectInTransaction();
	// the connection takes the session's time zone, and the kernel would render TIMESTAMPTZ bounds in it
	auto has_time_zone = FetchAll(connection.Execute("SELECT count(*) FROM duckdb_settings() WHERE name = 'TimeZone'"));
	if (!has_time_zone.empty() && has_time_zone[0][0].Get<int64_t>() > 0) {
		FetchAll(connection.Execute("SET TimeZone = 'UTC'"));
	}
	auto arrow = connection.Execute(sql, ArrowFormat());
	ArrowSchema schema;
	arrow.GetSchema(schema);
	try {
		while (true) {
			ArrowArray array;
			if (!arrow.FetchArray(array)) {
				break;
			}
			ffi::FFI_ArrowArray ffi_array;
			static_assert(sizeof(ffi_array) == sizeof(array), "Arrow array layouts differ");
			std::memcpy(&ffi_array, &array, sizeof(array));
			auto data =
			    ffi::get_engine_data(ffi_array, reinterpret_cast<const ffi::FFI_ArrowSchema *>(&schema), AllocateError);
			result.push_back(Unpack(data, "Failed to hand the added files to the Delta kernel"));
		}
	} catch (...) {
		schema.release(&schema);
		for (auto data : result) {
			ffi::free_engine_data(data);
		}
		throw;
	}
	schema.release(&schema);
	(void)target;
	return result;
}

bool DeltaTableExistsAt(Context &context, const std::string &path) {
	auto root = StripSlashes(ToDuckDBPath(path));
	return !context.GetFileSystem().Glob(root + "/_delta_log/*").empty();
}

bool DeltaLogExistsAt(Context &context, const std::string &path) {
	auto fs = context.GetFileSystem();
	auto root = StripSlashes(ToDuckDBPath(path));
	if (fs.IsRemote(root)) {
		// an object store has no directories: judge by content
		return DeltaTableExistsAt(context, path);
	}
	auto log = fs.Stat(root + "/_delta_log");
	return log && log->GetType() == FileType::DIRECTORY;
}

//===--------------------------------------------------------------------===//
// CREATE TABLE
//===--------------------------------------------------------------------===//
namespace {

//! The type Delta cannot store that a type holds, or empty when it can store it
std::optional<std::string> FindUnsupportedType(const LogicalType &type) {
	switch (type.GetTypeId()) {
	case LogicalTypeId::BOOLEAN:
	case LogicalTypeId::TINYINT:
	case LogicalTypeId::SMALLINT:
	case LogicalTypeId::INTEGER:
	case LogicalTypeId::BIGINT:
	case LogicalTypeId::FLOAT:
	case LogicalTypeId::DOUBLE:
	case LogicalTypeId::BLOB:
	case LogicalTypeId::DATE:
	case LogicalTypeId::TIMESTAMP_TZ:
	case LogicalTypeId::TIMESTAMP:
	case LogicalTypeId::VARIANT:
		return std::nullopt;
	case LogicalTypeId::VARCHAR:
		if (type.ToText() != "VARCHAR") {
			// a custom type over VARCHAR, e.g. JSON
			return type.ToText();
		}
		return std::nullopt;
	case LogicalTypeId::DECIMAL:
		if (type.GetDecimalWidth() >= 1 && type.GetDecimalWidth() <= MAX_DECIMAL_PRECISION) {
			return std::nullopt;
		}
		return type.ToText();
	case LogicalTypeId::STRUCT:
		for (idx_t i = 0; i < type.GetStructChildCount(); i++) {
			auto result = FindUnsupportedType(type.GetStructChildType(i));
			if (result) {
				return result;
			}
		}
		return std::nullopt;
	case LogicalTypeId::LIST:
		return FindUnsupportedType(type.GetListChildType());
	case LogicalTypeId::MAP: {
		auto result = FindUnsupportedType(type.GetMapKeyType());
		return result ? result : FindUnsupportedType(type.GetMapValueType());
	}
	default:
		return type.ToText();
	}
}

bool HoldsTypeId(const LogicalType &type, LogicalTypeId id) {
	if (type.GetTypeId() == id) {
		return true;
	}
	switch (type.GetTypeId()) {
	case LogicalTypeId::STRUCT:
		for (idx_t i = 0; i < type.GetStructChildCount(); i++) {
			if (HoldsTypeId(type.GetStructChildType(i), id)) {
				return true;
			}
		}
		return false;
	case LogicalTypeId::LIST:
		return HoldsTypeId(type.GetListChildType(), id);
	case LogicalTypeId::MAP:
		return HoldsTypeId(type.GetMapKeyType(), id) || HoldsTypeId(type.GetMapValueType(), id);
	default:
		return false;
	}
}

//! The collation of a VARCHAR a type holds, or empty when it holds none
std::string FindCollation(const LogicalType &type) {
	switch (type.GetTypeId()) {
	case LogicalTypeId::VARCHAR:
		return type.GetParamCount() > 0 ? type.GetParam(0).GetValue().ToText() : std::string();
	case LogicalTypeId::STRUCT:
		for (idx_t i = 0; i < type.GetStructChildCount(); i++) {
			auto collation = FindCollation(type.GetStructChildType(i));
			if (!collation.empty()) {
				return collation;
			}
		}
		return std::string();
	case LogicalTypeId::LIST:
		return FindCollation(type.GetListChildType());
	case LogicalTypeId::MAP: {
		auto collation = FindCollation(type.GetMapKeyType());
		return collation.empty() ? FindCollation(type.GetMapValueType()) : collation;
	}
	default:
		return std::string();
	}
}

bool HoldsMapWithListKey(const LogicalType &type) {
	switch (type.GetTypeId()) {
	case LogicalTypeId::STRUCT:
		for (idx_t i = 0; i < type.GetStructChildCount(); i++) {
			if (HoldsMapWithListKey(type.GetStructChildType(i))) {
				return true;
			}
		}
		return false;
	case LogicalTypeId::LIST:
		return HoldsMapWithListKey(type.GetListChildType());
	case LogicalTypeId::MAP: {
		auto key = type.GetMapKeyType();
		return key.GetTypeId() == LogicalTypeId::LIST || HoldsMapWithListKey(key) ||
		       HoldsMapWithListKey(type.GetMapValueType());
	}
	default:
		return false;
	}
}

std::string TypeIdName(LogicalTypeId id) {
	switch (id) {
	case LogicalTypeId::STRUCT:
		return "STRUCT";
	case LogicalTypeId::LIST:
		return "LIST";
	case LogicalTypeId::MAP:
		return "MAP";
	default:
		return "type";
	}
}

struct SchemaBuilder {
	const std::vector<std::pair<std::string, LogicalType>> *columns;
	std::string error;

	uintptr_t Check(ffi::ExternResult<uintptr_t> result) {
		if (result.tag == ffi::ExternResult<uintptr_t>::Tag::Err) {
			ThrowKernelError(result.err._0);
		}
		return result.ok._0;
	}

	uintptr_t VisitField(ffi::KernelSchemaVisitorState *state, const std::string &name, const LogicalType &type,
	                     bool nullable) {
		auto slice = ToDeltaString(name);
		switch (type.GetTypeId()) {
		case LogicalTypeId::BOOLEAN:
			return Check(ffi::visit_field_boolean(state, slice, nullable, nullptr, AllocateError));
		case LogicalTypeId::TINYINT:
			return Check(ffi::visit_field_byte(state, slice, nullable, nullptr, AllocateError));
		case LogicalTypeId::SMALLINT:
			return Check(ffi::visit_field_short(state, slice, nullable, nullptr, AllocateError));
		case LogicalTypeId::INTEGER:
			return Check(ffi::visit_field_integer(state, slice, nullable, nullptr, AllocateError));
		case LogicalTypeId::BIGINT:
			return Check(ffi::visit_field_long(state, slice, nullable, nullptr, AllocateError));
		case LogicalTypeId::FLOAT:
			return Check(ffi::visit_field_float(state, slice, nullable, nullptr, AllocateError));
		case LogicalTypeId::DOUBLE:
			return Check(ffi::visit_field_double(state, slice, nullable, nullptr, AllocateError));
		case LogicalTypeId::VARCHAR:
			return Check(ffi::visit_field_string(state, slice, nullable, nullptr, AllocateError));
		case LogicalTypeId::BLOB:
			return Check(ffi::visit_field_binary(state, slice, nullable, nullptr, AllocateError));
		case LogicalTypeId::DATE:
			return Check(ffi::visit_field_date(state, slice, nullable, nullptr, AllocateError));
		case LogicalTypeId::TIMESTAMP_TZ:
			return Check(ffi::visit_field_timestamp(state, slice, nullable, nullptr, AllocateError));
		case LogicalTypeId::TIMESTAMP:
			return Check(ffi::visit_field_timestamp_ntz(state, slice, nullable, nullptr, AllocateError));
		case LogicalTypeId::DECIMAL:
			return Check(ffi::visit_field_decimal(state, slice, static_cast<uint8_t>(type.GetDecimalWidth()),
			                                      static_cast<uint8_t>(type.GetDecimalScale()), nullable, nullptr,
			                                      AllocateError));
		case LogicalTypeId::VARIANT: {
			const std::string metadata_name = "metadata";
			const std::string value_name = "value";
			uintptr_t physical[2] = {
			    Check(ffi::visit_field_binary(state, ToDeltaString(metadata_name), false, nullptr, AllocateError)),
			    Check(ffi::visit_field_binary(state, ToDeltaString(value_name), false, nullptr, AllocateError))};
			auto physical_id = Check(ffi::visit_field_struct(state, slice, physical, 2, false, nullptr, AllocateError));
			return Check(ffi::visit_field_variant(state, slice, physical_id, nullable, nullptr, AllocateError));
		}
		case LogicalTypeId::STRUCT: {
			std::vector<uintptr_t> children;
			for (idx_t i = 0; i < type.GetStructChildCount(); i++) {
				children.push_back(VisitField(state, type.GetStructChildName(i), type.GetStructChildType(i), true));
			}
			return Check(ffi::visit_field_struct(state, slice, children.data(), children.size(), nullable, nullptr,
			                                     AllocateError));
		}
		case LogicalTypeId::LIST: {
			auto element = VisitField(state, "element", type.GetListChildType(), true);
			return Check(ffi::visit_field_array(state, slice, element, nullable, nullptr, AllocateError));
		}
		case LogicalTypeId::MAP: {
			auto key = VisitField(state, "key", type.GetMapKeyType(), false);
			auto value = VisitField(state, "value", type.GetMapValueType(), true);
			return Check(ffi::visit_field_map(state, slice, key, value, nullable, nullptr, AllocateError));
		}
		default:
			throw NotImplementedException("Delta CREATE TABLE does not support column '" + name + "' of type " +
			                              type.ToText());
		}
	}

	static uintptr_t Build(void *data, ffi::KernelSchemaVisitorState *state) {
		auto &builder = *static_cast<SchemaBuilder *>(data);
		try {
			std::vector<uintptr_t> fields;
			for (auto &column : *builder.columns) {
				fields.push_back(builder.VisitField(state, column.first, column.second, true));
			}
			const std::string root = "root";
			return builder.Check(ffi::visit_field_struct(state, ToDeltaString(root), fields.data(), fields.size(),
			                                             false, nullptr, AllocateError));
		} catch (std::exception &ex) {
			builder.error = ex.what();
		}
		return 0;
	}
};

uint8_t NullTypeTag(const LogicalType &type) {
	switch (type.GetTypeId()) {
	case LogicalTypeId::BOOLEAN:
		return 0;
	case LogicalTypeId::TINYINT:
		return 1;
	case LogicalTypeId::SMALLINT:
		return 2;
	case LogicalTypeId::INTEGER:
		return 3;
	case LogicalTypeId::BIGINT:
		return 4;
	case LogicalTypeId::FLOAT:
		return 5;
	case LogicalTypeId::DOUBLE:
		return 6;
	case LogicalTypeId::VARCHAR:
		return 7;
	case LogicalTypeId::BLOB:
		return 8;
	case LogicalTypeId::DATE:
		return 9;
	case LogicalTypeId::TIMESTAMP_TZ:
		return 10;
	case LogicalTypeId::TIMESTAMP:
		return 11;
	case LogicalTypeId::DECIMAL:
		return 12;
	default:
		throw NotImplementedException("Delta partition column of type " + type.ToText() + " is not supported");
	}
}

ffi::ExternResult<bool> InsertMarker(ffi::ExclusivePartitionValueMap *map, const std::string &name,
                                     const LogicalType &type, ffi::SharedExternEngine *engine) {
	auto slice = ToDeltaString(name);
	switch (type.GetTypeId()) {
	case LogicalTypeId::BOOLEAN:
		return ffi::partition_value_map_insert_bool(map, slice, false, engine);
	case LogicalTypeId::TINYINT:
		return ffi::partition_value_map_insert_byte(map, slice, 0, engine);
	case LogicalTypeId::SMALLINT:
		return ffi::partition_value_map_insert_short(map, slice, 0, engine);
	case LogicalTypeId::INTEGER:
		return ffi::partition_value_map_insert_int(map, slice, 0, engine);
	case LogicalTypeId::BIGINT:
		return ffi::partition_value_map_insert_long(map, slice, 0, engine);
	case LogicalTypeId::FLOAT:
		return ffi::partition_value_map_insert_float(map, slice, 0, engine);
	case LogicalTypeId::DOUBLE:
		return ffi::partition_value_map_insert_double(map, slice, 0, engine);
	case LogicalTypeId::VARCHAR: {
		static const char MARKER[] = "0";
		return ffi::partition_value_map_insert_string(map, slice, {MARKER, 1}, engine);
	}
	case LogicalTypeId::BLOB: {
		static const uint8_t MARKER = 0;
		return ffi::partition_value_map_insert_binary(map, slice, &MARKER, 1, engine);
	}
	case LogicalTypeId::DATE:
		return ffi::partition_value_map_insert_date(map, slice, 0, engine);
	case LogicalTypeId::TIMESTAMP_TZ:
		return ffi::partition_value_map_insert_timestamp(map, slice, 0, engine);
	case LogicalTypeId::TIMESTAMP:
		return ffi::partition_value_map_insert_timestamp_ntz(map, slice, 0, engine);
	case LogicalTypeId::DECIMAL:
		return ffi::partition_value_map_insert_decimal(map, slice, 0, 0, static_cast<uint8_t>(type.GetDecimalWidth()),
		                                               static_cast<uint8_t>(type.GetDecimalScale()), engine);
	default:
		throw NotImplementedException("Delta partition column of type " + type.ToText() + " is not supported");
	}
}

void CreateDirectories(Context &context, const std::string &path) {
	auto fs = context.GetFileSystem();
	if (fs.IsRemote(path) || fs.Exists(path)) {
		return;
	}
	std::string current;
	idx_t pos = 0;
	while (pos <= path.size()) {
		auto next = path.find('/', pos);
		if (next == std::string::npos) {
			next = path.size();
		}
		current = path.substr(0, next);
		if (!current.empty() && !fs.Exists(current)) {
			fs.CreateDirectory(current);
		}
		pos = next + 1;
	}
}

} // namespace

void CheckCreatableColumn(const std::string &statement, const std::string &name, const LogicalType &type,
                          const std::string &hint) {
	auto collation = FindCollation(type);
	if (!collation.empty()) {
		// a cast to VARCHAR keeps the collation, so there is no cast to suggest
		throw NotImplementedException("Column collations are not supported for Delta tables: " + statement +
		                              ", column '" + name + "' holds a VARCHAR COLLATE " + collation +
		                              ". The collation survives casts and string functions: write the column from "
		                              "an uncollated source");
	}
	auto unsupported = FindUnsupportedType(type);
	if (unsupported) {
		auto text = type.ToText();
		auto nested = *unsupported == text ? std::string() : " (it holds a " + *unsupported + ")";
		std::string reason = "Delta has no such type";
		auto advice = hint;
		if (StartsWith(*unsupported, "INTERVAL")) {
			reason = "writing Delta intervals is not supported yet";
		} else if (StartsWith(*unsupported, "DECIMAL")) {
			reason = "Delta decimals support at most 38 digits of precision";
			advice = "Declare or cast it as a decimal of at most 38 digits, e.g. DECIMAL(38,37) or "
			         "::DECIMAL(38,37); SET max_decimal_width = 38 keeps decimal arithmetic within 38 digits.";
		}
		throw NotImplementedException(statement + " does not support column '" + name + "' of type " + text + nested +
		                              ": " + reason + ". " + advice);
	}
	if (type.GetTypeId() != LogicalTypeId::VARIANT && HoldsTypeId(type, LogicalTypeId::VARIANT)) {
		throw NotImplementedException(statement + " does not support column '" + name +
		                              "' with a VARIANT nested in a " + TypeIdName(type.GetTypeId()) +
		                              " yet; only top-level VARIANT columns can be written");
	}
	if (HoldsMapWithListKey(type)) {
		throw NotImplementedException(statement + " does not support column '" + name + "' of type " + type.ToText() +
		                              ": a MAP with a LIST key is a non-nullable list in Delta, which INSERT cannot "
		                              "write yet");
	}
}

std::vector<std::string> ResolvePartitionColumns(const std::vector<std::pair<std::string, LogicalType>> &columns,
                                                 const std::vector<std::string> &keys, const std::string &statement,
                                                 const std::string &clause) {
	std::vector<std::string> result;
	for (auto &raw_key : keys) {
		auto key = raw_key;
		if (key.size() >= 2 && key.front() == '"' && key.back() == '"') {
			key = ParseQuotedPath(key)[0];
		}
		const std::pair<std::string, LogicalType> *match = nullptr;
		for (auto &column : columns) {
			if (Lower(column.first) == Lower(key)) {
				match = &column;
				break;
			}
		}
		if (!match) {
			throw BinderException(statement + ": " + clause + " names column '" + key +
			                      "', which the table does not have");
		}
		auto &type = match->second;
		auto id = type.GetTypeId();
		if (id == LogicalTypeId::STRUCT || id == LogicalTypeId::LIST || id == LogicalTypeId::MAP ||
		    id == LogicalTypeId::VARIANT) {
			throw NotImplementedException(statement + " does not support partitioning on column '" + match->first +
			                              "' of type " + type.ToText() +
			                              ": a Delta partition column must have a primitive type");
		}
		if (id == LogicalTypeId::BLOB) {
			throw NotImplementedException(
			    statement + " does not support partitioning on column '" + match->first +
			    "' of type BLOB: Delta stores partition values as text, which cannot hold arbitrary bytes. Partition "
			    "on another column, or on a VARCHAR column holding a text form of it, e.g. hex(" +
			    match->first + ").");
		}
		if (std::find(result.begin(), result.end(), match->first) != result.end()) {
			throw BinderException(statement + ": " + clause + " names column '" + match->first + "' twice");
		}
		result.push_back(match->first);
	}
	return result;
}

CreateTableTransaction::CreateTableTransaction(Context &context, Request request_p) : request(std::move(request_p)) {
	request.path = ToDeltaPath(context, request.path);
	CheckFileAccess(context, request.path);
	CreateDirectories(context, StripSlashes(ToDuckDBPath(request.path)));
	engine = CreateEngine(context, request.path);
	SchemaBuilder schema_builder;
	schema_builder.columns = &request.columns;
	ffi::EngineSchema engine_schema {&schema_builder, SchemaBuilder::Build};
	const std::string engine_info = "DuckDB";
	auto builder_result = ffi::new_create_table_txn_builder(
	    ToDeltaString(request.path), &engine_schema, ToDeltaString(engine_info), request.data_change, engine->engine);
	if (builder_result.tag == ffi::ExternResult<ffi::ExclusiveCreateTableTransactionBuilder *>::Tag::Err) {
		if (!schema_builder.error.empty()) {
			try {
				ThrowKernelError(builder_result.err._0);
			} catch (std::exception &) {
			}
			throw NotImplementedException(schema_builder.error);
		}
		ThrowKernelError(builder_result.err._0);
	}
	auto builder = builder_result.ok._0;
	if (!request.partition_columns.empty()) {
		std::vector<ffi::KernelStringSlice> slices;
		for (auto &column : request.partition_columns) {
			slices.push_back(ToDeltaString(column));
		}
		builder = Unpack(ffi::create_table_txn_builder_with_partition_columns(builder, slices.data(), slices.size(),
		                                                                      engine->engine));
	}
	for (auto &property : request.properties) {
		builder = Unpack(ffi::create_table_txn_builder_with_table_property(
		    builder, ToDeltaString(property.first), ToDeltaString(property.second), engine->engine));
	}
	if (request.catalog_table_id.empty()) {
		transaction = Unpack(ffi::create_table_txn_builder_build(builder, engine->engine));
		return;
	}
	// A catalog-managed table's version 0 goes through the catalog's committer, as every later commit does
	ffi::MutableCommitter *committer;
	try {
		committer = MakeCatalogCommitter(request.catalog_table_id, nullptr);
	} catch (...) {
		ffi::free_create_table_txn_builder(builder);
		throw;
	}
	transaction = Unpack(ffi::create_table_txn_builder_build_with_committer(builder, engine->engine, committer));
}

CreateTableTransaction::~CreateTableTransaction() {
	if (transaction) {
		ffi::free_create_table_txn(transaction);
	}
}

WriteTarget CreateTableTransaction::GetWriteTarget(const std::string &table_name) {
	auto mode = ColumnMappingMode::NONE;
	bool iceberg_compat = false;
	bool mode_given = false;
	for (auto &property : request.properties) {
		if (property.first == "delta.columnMapping.mode") {
			auto value = Lower(property.second);
			mode = value == "id" ? ColumnMappingMode::ID : value == "name" ? ColumnMappingMode::NAME : mode;
			mode_given = true;
		}
		if ((property.first == "delta.enableIcebergCompatV2" || property.first == "delta.enableIcebergCompatV3") &&
		    Lower(property.second) == "true") {
			iceberg_compat = true;
		}
	}
	if (iceberg_compat && !mode_given) {
		// IcebergCompat needs column mapping, which the kernel then enables in name mode
		mode = ColumnMappingMode::NAME;
	}
	auto write_context_for = [&](std::optional<idx_t> marked) {
		if (request.partition_columns.empty()) {
			return Unpack(ffi::create_table_txn_get_unpartitioned_write_context(transaction, engine->engine));
		}
		auto map = ffi::partition_value_map_new();
		try {
			for (idx_t i = 0; i < request.partition_columns.size(); i++) {
				auto &name = request.partition_columns[i];
				LogicalType type = request.columns[0].second.Copy();
				for (auto &column : request.columns) {
					if (column.first == name) {
						type = column.second.Copy();
					}
				}
				auto is_decimal = type.GetTypeId() == LogicalTypeId::DECIMAL;
				Unpack(marked && *marked == i
				           ? InsertMarker(map, name, type, engine->engine)
				           : ffi::partition_value_map_insert_null(
				                 map, ToDeltaString(name), NullTypeTag(type),
				                 is_decimal ? static_cast<uint8_t>(type.GetDecimalWidth()) : 0,
				                 is_decimal ? static_cast<uint8_t>(type.GetDecimalScale()) : 0, engine->engine));
			}
		} catch (...) {
			ffi::free_partition_value_map(map);
			throw;
		}
		return Unpack(ffi::create_table_txn_get_partitioned_write_context(transaction, map, engine->engine));
	};
	auto write_context = write_context_for(std::nullopt);
	auto schema = ffi::get_write_schema(write_context);
	auto physical_schema = ffi::get_physical_write_schema(write_context);
	std::vector<DeltaColumn> data_columns;
	std::vector<DeltaColumn> physical_columns;
	try {
		data_columns = VisitSchema(engine->engine, schema, mode);
		physical_columns = VisitSchema(engine->engine, physical_schema, ColumnMappingMode::NONE);
	} catch (...) {
		ffi::free_schema(schema);
		ffi::free_schema(physical_schema);
		ffi::free_write_context(write_context);
		throw;
	}
	ffi::free_schema(schema);
	ffi::free_schema(physical_schema);
	ffi::free_write_context(write_context);

	WriteTarget target;
	target.path = request.path;
	target.table_name = table_name;
	target.partition_columns = request.partition_columns;
	auto mapped = mode != ColumnMappingMode::NONE && AnyMapped(data_columns);
	std::vector<std::string> partition_physical;
	for (idx_t i = 0; i < request.partition_columns.size(); i++) {
		if (!mapped) {
			partition_physical.push_back(request.partition_columns[i]);
			continue;
		}
		auto marked_context = write_context_for(i);
		std::vector<std::string> names;
		ffi::visit_partition_values(
		    marked_context, &names,
		    [](ffi::NullableCvoid context, ffi::KernelStringSlice key, ffi::KernelStringSlice, bool is_null) {
			    if (!is_null) {
				    static_cast<std::vector<std::string> *>(context)->push_back(FromDeltaString(key));
			    }
		    });
		ffi::free_write_context(marked_context);
		if (names.size() != 1) {
			throw InternalException("Delta create transaction reported " + std::to_string(names.size()) +
			                        " physical names for partition column '" + request.partition_columns[i] + "'");
		}
		partition_physical.push_back(names[0]);
	}
	idx_t materialized = 0;
	std::vector<const DeltaColumn *> partition_fields(request.partition_columns.size(), nullptr);
	for (idx_t i = 0; i < request.partition_columns.size(); i++) {
		for (auto &physical : physical_columns) {
			if (physical.name == partition_physical[i]) {
				partition_fields[i] = &physical;
				materialized++;
				break;
			}
		}
	}
	idx_t next_data = 0;
	for (auto &column : request.columns) {
		auto partition = std::find(request.partition_columns.begin(), request.partition_columns.end(), column.first);
		if (partition != request.partition_columns.end()) {
			auto index = static_cast<idx_t>(partition - request.partition_columns.begin());
			DeltaColumn result;
			result.name = column.first;
			result.type = column.second.ToText();
			if (mapped) {
				result.physical_name = partition_physical[index];
				if (partition_fields[index]) {
					result.field_id = partition_fields[index]->field_id;
				}
			}
			target.columns.push_back(std::move(result));
			continue;
		}
		if (next_data >= data_columns.size() || data_columns[next_data].name != column.first) {
			throw InternalException("Delta create transaction's write schema does not list column '" + column.first +
			                        "' in table order");
		}
		target.columns.push_back(std::move(data_columns[next_data++]));
	}
	target.mapped = mapped;
	target.write_partition_columns =
	    !mapped || (!request.partition_columns.empty() && materialized == request.partition_columns.size());
	for (auto &property : request.properties) {
		if (property.first == "delta.enableVariantShredding" && Lower(property.second) == "true") {
			target.variant_shredding = true;
		}
	}
	return target;
}

void CreateTableTransaction::AddFiles(const std::vector<ffi::ExclusiveEngineData *> &data) {
	for (auto entry : data) {
		ffi::create_table_txn_add_files(transaction, entry);
		added_files++;
	}
}

uint64_t CreateTableTransaction::Commit(Context &context) {
	if (!transaction) {
		throw InternalException("CreateTableTransaction::Commit after the transaction was consumed");
	}
	auto to_commit = transaction;
	transaction = nullptr;
	auto committed = Unpack(ffi::create_table_txn_commit(to_commit, engine->engine));
	auto version = ffi::committed_transaction_version(&committed);
	ffi::free_committed_transaction(committed);
	auto path = request.path;
	while (path.size() > 1 && path.back() == '/') {
		path.pop_back();
	}
	DeltaLog(context, LogLevel::LOG_DEBUG, "delta.CreateTable",
	         "Created " + path + " at version " + std::to_string(version) + ", adding " + std::to_string(added_files) +
	             " files with data_change " + (request.data_change ? "true" : "false"));
	return version;
}

//===--------------------------------------------------------------------===//
// COPY ... TO ... (FORMAT delta)
//===--------------------------------------------------------------------===//
namespace {

constexpr const char *COPY_STATEMENT = "Delta COPY TO";
constexpr const char *COPY_ROWS = "__delta_copy_rows";

//! COPY's generic options, which the function receives as its own and which say nothing about a table
constexpr const char *GENERIC_COPY_OPTIONS[] = {
    "use_tmp_file",
    "overwrite_or_ignore",
    "overwrite",
    "append",
    "filename_pattern",
    "file_extension",
    "per_thread_output",
    "batch_size",
    "row_group_size",
    "batch_size_bytes",
    "row_group_size_bytes",
    "file_size_bytes",
    "batches_per_file",
    "row_groups_per_file",
    "order_by",
    "return_files",
    "return_stats",
    "return_column_types",
    "preserve_order",
    "write_partition_columns",
    "write_empty_file",
    "hive_file_pattern",
};

bool IsGenericCopyOption(const std::string &name) {
	auto lower = Lower(name);
	for (auto option : GENERIC_COPY_OPTIONS) {
		if (lower == option) {
			return true;
		}
	}
	return false;
}

//! The values of an option: a TUPLE when it was given more than one
std::vector<Value> OptionValues(Value value) {
	std::vector<Value> result;
	if (!value.IsNull() && value.GetLogicalType().GetTypeId() == LogicalTypeId::TUPLE) {
		for (idx_t i = 0; i < value.GetChildCount(); i++) {
			result.push_back(value.GetChild(i));
		}
	} else {
		result.push_back(std::move(value));
	}
	return result;
}

//! An unknown option, with the options it may have meant, as DuckDB refuses an undeclared one
[[noreturn]] void ThrowUnknownCopyOption(const std::string &name) {
	std::vector<std::string> candidates = {"partition_by", "with_properties"};
	for (auto &key : KnownDeltaPropertyKeys()) {
		candidates.push_back(key);
	}
	auto lower = Lower(name);
	auto common_prefix = [&](const std::string &candidate) {
		auto other = Lower(candidate);
		idx_t length = 0;
		while (length < lower.size() && length < other.size() && lower[length] == other[length]) {
			length++;
		}
		return length;
	};
	std::stable_sort(candidates.begin(), candidates.end(),
	                 [&](const std::string &a, const std::string &b) { return common_prefix(a) > common_prefix(b); });
	std::string message = "Unrecognized option \"" + name + "\" for delta\nCandidate options: ";
	for (idx_t i = 0; i < candidates.size() && i < 5; i++) {
		message += (i ? ", \"" : "\"") + candidates[i] + "\"";
	}
	throw NotImplementedException(message);
}

//! COPY lowercases option names and does not parse a dotted one, while Delta property keys are dotted and
//! case-sensitive, so the table properties come as one option, a MAP or a STRUCT, keys as given
std::vector<std::pair<std::string, std::string>> GetWithProperties(const std::vector<Value> &values) {
	if (values.size() != 1 || values[0].IsNull()) {
		throw BinderException("Delta COPY TO: WITH_PROPERTIES takes one MAP or STRUCT, e.g. "
		                      "WITH_PROPERTIES {'delta.appendOnly': 'true'}");
	}
	auto &value = values[0];
	auto type = value.GetLogicalType();
	std::vector<std::pair<std::string, std::string>> result;
	auto add = [&](const std::string &key, const Value &property) {
		if (property.IsNull()) {
			throw BinderException("NULL is not a valid value for Delta table property '" + key + "'");
		}
		CheckDeltaPropertyKey(key, COPY_STATEMENT);
		result.emplace_back(key, property.ToText());
	};
	switch (type.GetTypeId()) {
	case LogicalTypeId::STRUCT:
		for (idx_t i = 0; i < value.GetChildCount(); i++) {
			add(type.GetStructChildName(i), value.GetChild(i));
		}
		break;
	case LogicalTypeId::MAP:
		for (idx_t i = 0; i + 1 < value.GetChildCount(); i += 2) {
			add(value.GetChild(i).ToText(), value.GetChild(i + 1));
		}
		break;
	default:
		throw BinderException("Delta COPY TO: WITH_PROPERTIES takes a MAP or a STRUCT, not " + type.ToText());
	}
	return result;
}

CreateTableTransaction::Request CopyRequest(const CreateTableTransaction::Request &request) {
	CreateTableTransaction::Request result;
	result.path = request.path;
	for (auto &column : request.columns) {
		result.columns.emplace_back(column.first, column.second.Copy());
	}
	result.partition_columns = request.partition_columns;
	result.properties = request.properties;
	result.data_change = request.data_change;
	result.catalog_table_id = request.catalog_table_id;
	return result;
}

struct DeltaCopyData {
	explicit DeltaCopyData(CreateTableTransaction::Request request_p)
	    : request(std::move(request_p)), committed(std::make_shared<std::atomic<bool>>(false)) {
	}
	DeltaCopyData(const DeltaCopyData &other)
	    : request(CopyRequest(other.request)), path(other.path), column_names(other.column_names),
	      committed(other.committed) {
	}

	CreateTableTransaction::Request request;
	//! The path as the statement gives it
	std::string path;
	std::vector<std::string> column_names;
	//! Whether this plan created its table: a prepared COPY creates it once
	std::shared_ptr<std::atomic<bool>> committed;
};

struct DeltaCopyState {
	std::mutex lock;
	std::optional<ColumnDataCollection> rows;
};

void DeltaCopyBind(CopyFunction::CopyToBindInput &input) {
	auto &context = input.GetContext();
	auto path = input.GetFilePath();
	if (path.empty()) {
		throw BinderException("Delta COPY TO needs the path of the table to create");
	}
	CreateTableTransaction::Request request;
	request.path = path;
	request.data_change = true;
	std::vector<std::string> column_names;
	for (idx_t i = 0; i < input.GetColumnCount(); i++) {
		auto name = input.GetColumnName(i);
		auto type = input.GetColumnType(i);
		// before the options, as CREATE and CREATE TABLE AS refuse columns before theirs
		CheckCreatableColumn(COPY_STATEMENT, name, type,
		                     "Cast the column in the query to a type Delta can store, e.g. ::BIGINT or ::VARCHAR.");
		column_names.push_back(name);
		request.columns.emplace_back(name, std::move(type));
	}

	std::vector<std::pair<std::string, std::string>> bare_properties;
	for (idx_t i = 0; i < input.GetOptionCount(); i++) {
		auto key = input.GetOptionName(i);
		auto values = OptionValues(input.GetOptionValue(i));
		if (Lower(key) == "partition_by") {
			std::vector<std::string> keys;
			for (auto &value : values) {
				if (value.IsNull()) {
					throw BinderException("Delta COPY TO: PARTITION_BY takes column names, not NULL");
				}
				keys.push_back(value.ToText());
			}
			request.partition_columns = ResolvePartitionColumns(request.columns, keys, COPY_STATEMENT, "PARTITION_BY");
			continue;
		}
		if (Lower(key) == "with_properties") {
			auto properties = GetWithProperties(values);
			request.properties.insert(request.properties.end(), properties.begin(), properties.end());
			continue;
		}
		auto known = FindDeltaPropertyKey(key);
		if (!known.empty()) {
			if (values.size() != 1 || values[0].IsNull()) {
				throw BinderException("Delta COPY TO: table property '" + known + "' takes one value");
			}
			bare_properties.emplace_back(known, values[0].ToText());
			continue;
		}
		if (IsGenericCopyOption(key)) {
			throw NotImplementedException(
			    "Delta COPY TO does not take the option '" + Lower(key) +
			    "': it takes PARTITION_BY, WITH_PROPERTIES {...} and known delta.* table "
			    "properties. It always creates a new table, and writes the files as the table "
			    "needs them");
		}
		ThrowUnknownCopyOption(key);
	}
	for (auto &property : bare_properties) {
		for (auto &given : request.properties) {
			if (given.first == property.first) {
				throw BinderException("Delta COPY TO: table property '" + property.first +
				                      "' is given both as an option and in WITH_PROPERTIES; give it once");
			}
		}
		request.properties.push_back(property);
	}
	// as CREATE takes its `location` option: it names the path, which here is COPY's target
	bool has_location = false;
	std::vector<std::pair<std::string, std::string>> properties;
	for (auto &property : request.properties) {
		auto lower = Lower(property.first);
		if (lower == "path") {
			throw BinderException("Delta COPY TO names the destination with 'location', not 'path'");
		}
		if (lower != "location") {
			properties.push_back(property);
			continue;
		}
		if (has_location) {
			throw BinderException("Delta COPY TO: 'location' is given twice");
		}
		has_location = true;
		if (ToDeltaPath(context, property.second) != ToDeltaPath(context, path)) {
			throw NotImplementedException("Delta COPY TO can only create a table at its target path ('" + path +
			                              "'), not at '" + property.second + "'");
		}
	}
	request.properties = std::move(properties);
	std::sort(request.properties.begin(), request.properties.end());
	for (idx_t i = 1; i < request.properties.size(); i++) {
		if (request.properties[i].first == request.properties[i - 1].first) {
			throw BinderException("Delta COPY TO: table property '" + request.properties[i].first + "' is given twice");
		}
	}
	if (DeltaLogExistsAt(context, path)) {
		throw Exception(DUCKDB_V2_ERROR_DATABASE_CATALOG, "Delta COPY TO creates a new Delta table, but '" + path +
		                                                      "' already holds one: choose another path");
	}
	DeltaCopyData data(std::move(request));
	data.path = path;
	data.column_names = std::move(column_names);
	input.SetBindData<DeltaCopyData>(std::move(data));
}

void DeltaCopyInit(CopyFunction::CopyToInitInput &input) {
	input.SetInitData<DeltaCopyState>();
}

void DeltaCopyBatch(CopyFunction::CopyToBatchInput &input) {
	input.SetBatchData<ColumnDataCollection>(input.TakeBatch());
}

void DeltaCopyFlush(CopyFunction::CopyToFlushInput &input) {
	auto &state = input.GetInitData<DeltaCopyState>();
	auto &batch = input.GetBatchData<ColumnDataCollection>();
	std::lock_guard<std::mutex> guard(state.lock);
	if (!state.rows) {
		state.rows.emplace(std::move(batch));
	} else {
		state.rows->Combine(std::move(batch));
	}
}

//! The COPY that writes the files of the target, from the write stage an insert declares
struct CopyWriteStage {
	void WriteFiles(const std::string &, const std::string &path_p) {
		path = path_p;
	}
	void SetWriteOption(const std::string &name, const Value &value) {
		if (name == "PARTITION_BY") {
			partition_by.push_back(SQLIdentifier(value.ToText()));
		} else if (name == "PARTITION_PATH") {
			options += ", PARTITION_PATH " + value.ToText();
		} else {
			options += ", " + name + " " + value.ToSQLString();
		}
	}
	void AddWriteColumn(const std::string &name, const std::string &expression) {
		columns.push_back(expression + " AS " + SQLIdentifier(name));
	}
	std::string ToSQL() const {
		std::string select;
		for (auto &column : columns) {
			select += (select.empty() ? "" : ", ") + column;
		}
		std::string partitions;
		for (auto &column : partition_by) {
			partitions += (partitions.empty() ? "" : ", ") + column;
		}
		return "COPY (SELECT " + (select.empty() ? std::string("*") : select) + " FROM " + COPY_ROWS + ") TO " +
		       SQLString(path) + " (FORMAT parquet, RETURN_STATS" +
		       (partitions.empty() ? std::string() : ", PARTITION_BY (" + partitions + ")") + options + ")";
	}

	std::string path;
	std::string options;
	std::vector<std::string> partition_by;
	std::vector<std::string> columns;
};

std::map<std::string, std::map<std::string, std::string>> ColumnStatistics(const Value &value) {
	std::map<std::string, std::map<std::string, std::string>> result;
	for (idx_t i = 0; !value.IsNull() && i + 1 < value.GetChildCount(); i += 2) {
		auto &stats = result[value.GetChild(i).ToText()];
		auto entries = value.GetChild(i + 1);
		for (idx_t j = 0; !entries.IsNull() && j + 1 < entries.GetChildCount(); j += 2) {
			auto entry = entries.GetChild(j + 1);
			if (!entry.IsNull()) {
				stats[entries.GetChild(j).ToText()] = entry.ToText();
			}
		}
	}
	return result;
}

std::set<std::string> FilesBelow(Context &context, const std::string &root) {
	try {
		auto files = context.GetFileSystem().Glob(root + "/**");
		return std::set<std::string>(files.begin(), files.end());
	} catch (std::exception &) {
		return {};
	}
}

void DeltaCopyFinalize(CopyFunction::CopyToFinalizeInput &input) {
	auto &context = input.GetContext();
	auto &data = input.GetBindData<DeltaCopyData>();
	auto &state = input.GetInitData<DeltaCopyState>();
	if (DeltaLogExistsAt(context, data.path)) {
		throw Exception(DUCKDB_V2_ERROR_DATABASE_CATALOG,
		                std::string("Delta COPY TO creates a new Delta table, but '") + data.path +
		                    (data.committed->load() ? "' already holds one: choose another path"
		                                            : "' already holds one, created while this statement ran: choose "
		                                              "another path"));
	}
	CreateTableTransaction create(context, CopyRequest(data.request));
	auto target = create.GetWriteTarget(data.path);
	auto root = RootDirectory(target);
	auto existing = FilesBelow(context, root);
	std::vector<DeltaAddedFile> files;
	try {
		if (state.rows && state.rows->GetRowCount() > 0) {
			CopyWriteStage stage;
			PlanWriteStage(stage, context.GetFactory(), target);
			auto connection = context.ConnectInTransaction();
			auto statements = connection.ParseSQL(stage.ToSQL());
			auto statement = statements.Next();
			statement.AddCollection(COPY_ROWS, *state.rows, data.column_names);
			std::vector<VirtualTableModification::WrittenFile> written;
			std::vector<Value> partition_maps;
			for (auto &row : FetchAll(connection.Execute(statement))) {
				VirtualTableModification::WrittenFile file;
				file.path = GetText(row[0]);
				file.row_count = static_cast<idx_t>(std::stoull(GetText(row[1])));
				file.file_size = static_cast<idx_t>(std::stoull(GetText(row[2])));
				file.column_statistics = ColumnStatistics(row[4]);
				written.push_back(std::move(file));
				partition_maps.push_back(CopyValue(context.GetFactory(), row[5]));
			}
			files = CollectWrittenFiles(context, written, partition_maps, target);
		}
		create.AddFiles(MakeAddFilesData(context, target, files));
		create.Commit(context);
	} catch (std::exception &ex) {
		std::string message = ex.what();
		bool taken = false;
		try {
			taken = DeltaTableExistsAt(context, create.request.path);
		} catch (...) {
		}
		std::vector<std::string> added;
		for (auto &file : FilesBelow(context, root)) {
			if (!existing.count(file)) {
				added.push_back(file);
			}
		}
		RemoveWrittenFiles(context, added, target);
		if (taken) {
			throw Exception(DUCKDB_V2_ERROR_DATABASE_CATALOG,
			                "Delta COPY TO creates a new Delta table, but '" + data.path +
			                    "' already holds one, created while this statement ran: choose another path (" +
			                    message + ")");
		}
		throw;
	}
	data.committed->store(true);
}

} // namespace

void RegisterCopyFunction(Extension &extension, Factory &factory) {
	auto copy = CopyFunction::Create(factory);
	copy.SetName("delta")
	    .SetHandlesGenericOptions(true)
	    .SetCopyToBindCallback(DeltaCopyBind)
	    .SetCopyToInitCallback(DeltaCopyInit)
	    .SetCopyToBatchCallback(DeltaCopyBatch)
	    .SetCopyToFlushCallback(DeltaCopyFlush)
	    .SetCopyToFinalizeCallback(DeltaCopyFinalize);
	extension.Register(copy);
}

} // namespace delta_v2
