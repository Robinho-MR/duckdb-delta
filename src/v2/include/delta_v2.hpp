//===----------------------------------------------------------------------===//
//                         DuckDB
//
// delta_v2.hpp
//
// Delta on DuckDB's stable C++ API (tools/cpp/duckdb_cpp.hpp). delta-kernel-rs
// resolves snapshots, lists the files of a scan and commits; read_parquet reads
// the files in reader mode and COPY ... (FORMAT parquet) writes them.
//===----------------------------------------------------------------------===//

#pragma once

#include "duckdb_cpp_extension.hpp"
#include "delta_kernel_ffi.hpp"

#include <map>
#include <memory>
#include <mutex>
#include <optional>
#include <string>
#include <vector>

namespace delta_v2 {

using namespace duckdb::cxx;

constexpr const char *LOG_TYPE = "delta";
constexpr const char *COLUMN_MAPPING_POLICY_SETTING = "delta_column_mapping_policy";

//===--------------------------------------------------------------------===//
// Utilities
//===--------------------------------------------------------------------===//
std::string SQLString(const std::string &text);
std::string SQLIdentifier(const std::string &text);
std::string Lower(std::string text);
bool StartsWith(const std::string &text, const std::string &prefix);
bool EndsWith(const std::string &text, const std::string &suffix);
std::vector<std::vector<Value>> FetchAll(QueryResult result);
std::vector<std::vector<Value>> QueryInTransaction(Context &context, const std::string &sql);
std::string GetText(const Value &value);
//! A copy of a value
Value CopyValue(Factory &factory, const Value &value);
//! Logs to the delta log types (e.g. "delta.Commit"), which `Context::Log` records under that name
void DeltaLog(Context &context, LogLevel level, const std::string &type, const std::string &message);
//! The setting of the context, or nothing when it is not set
std::optional<Value> GetSetting(Context &context, const std::string &name);
//! Civil date and time (UTC) of microseconds since the epoch
struct CivilTime {
	int64_t year, month, day, hour, minute, second, micros;
};
CivilTime ToCivil(int64_t epoch_micros);
//! Days since the epoch of a civil date
int64_t DaysFromCivil(int64_t year, int64_t month, int64_t day);
//! "YYYY-MM-DD HH:MM:SS[.ffffff]" of microseconds since the epoch
std::string FormatTimestamp(int64_t epoch_micros);
//! Parses DuckDB's text form of a timestamp, with an optional "+HH[:MM]" or "Z" offset, to UTC microseconds
bool ParseTimestamp(const std::string &text, int64_t &epoch_micros, bool &has_offset);

//===--------------------------------------------------------------------===//
// Kernel
//===--------------------------------------------------------------------===//
ffi::KernelStringSlice ToDeltaString(const std::string &text);
std::string FromDeltaString(ffi::KernelStringSlice slice);
ffi::EngineError *AllocateError(ffi::FFIKernelError etype, ffi::KernelStringSlice msg);
ffi::NullableCvoid AllocateString(ffi::KernelStringSlice slice);
//! Throws the error a kernel call failed with
[[noreturn]] void ThrowKernelError(ffi::EngineError *error, const std::string &context = std::string());

template <class T>
T Unpack(ffi::ExternResult<T> result, const std::string &context = std::string()) {
	if (result.tag == ffi::ExternResult<T>::Tag::Err) {
		ThrowKernelError(result.err._0, context);
	}
	return result.ok._0;
}

//! Whether the kernel error of a catalog-managed table read without max_catalog_version
bool IsMissingMaxCatalogVersion(const std::string &message);

struct KernelEngine {
	explicit KernelEngine(ffi::SharedExternEngine *engine) : engine(engine) {
	}
	~KernelEngine() {
		ffi::free_engine(engine);
	}
	KernelEngine(const KernelEngine &) = delete;
	KernelEngine &operator=(const KernelEngine &) = delete;
	ffi::SharedExternEngine *engine;
};

struct KernelSnapshot {
	explicit KernelSnapshot(ffi::SharedSnapshot *snapshot) : snapshot(snapshot) {
	}
	~KernelSnapshot() {
		ffi::free_snapshot(snapshot);
	}
	KernelSnapshot(const KernelSnapshot &) = delete;
	KernelSnapshot &operator=(const KernelSnapshot &) = delete;
	ffi::SharedSnapshot *snapshot;
};

//! An engine for the table at `path`, with the credentials of the secret that applies to it
std::shared_ptr<KernelEngine> CreateEngine(Context &context, const std::string &path);
//! The path in DuckDB's form: file:// URLs become local paths
std::string ToDuckDBPath(const std::string &path);
//! The path as the kernel takes it: absolute, with a trailing slash
std::string ToDeltaPath(Context &context, const std::string &path);
//! Throws unless the configuration allows accessing the path
void CheckFileAccess(Context &context, const std::string &path);

enum class ColumnMappingMode : uint8_t { NONE, ID, NAME };

//! A column (or a field) of a Delta schema
struct DeltaColumn {
	std::string name;
	//! The DuckDB type, as SQL
	std::string type;
	//! STRUCT, LIST, MAP or empty for any other type
	std::string nested;
	bool nullable = true;
	std::optional<int32_t> field_id;
	//! Whether the field id is derived from the parent's, for a list element or map entry the log gives none
	bool field_id_derived = false;
	std::string physical_name;
	//! The `__CHAR_VARCHAR_TYPE_STRING` annotation, e.g. "varchar(5)"
	std::string char_varchar_type;
	std::vector<DeltaColumn> children;
	//! The name a column takes in the files of a column-mapped table
	const std::string &WrittenName() const {
		return physical_name.empty() ? name : physical_name;
	}
};

//! The DuckDB type of a column whose fields are named physically, as the files of a column-mapped table hold it
std::string WrittenType(const DeltaColumn &column);

//! A string width bound, from the `__CHAR_VARCHAR_TYPE_STRING` annotation of a column
struct StringWidthBound {
	std::vector<std::string> path;
	idx_t width;
	bool is_char;
};

//! Time travel: a version, a timestamp, or the latest
struct TimeTravel {
	std::optional<uint64_t> version;
	std::optional<int64_t> timestamp_ms;
};

//! A snapshot of a table and what the scans and writes of it need to know
struct DeltaTable {
	std::string path;
	std::shared_ptr<KernelEngine> engine;
	std::shared_ptr<KernelSnapshot> snapshot;
	uint64_t version = 0;
	ColumnMappingMode mapping_mode = ColumnMappingMode::NONE;
	std::vector<DeltaColumn> columns;
	//! The logical names of the partition columns
	std::vector<std::string> partition_columns;
	std::map<std::string, std::string> properties;
	std::vector<std::string> writer_features;
	bool catalog_managed = false;

	const DeltaColumn *FindColumn(const std::string &name) const;
	bool HasWriterFeature(const std::string &feature) const;
	std::vector<StringWidthBound> GetStringWidthBounds() const;
};

//! Options of a snapshot: time travel, a log tail, a catalog version
struct SnapshotOptions {
	TimeTravel time_travel;
	//! Paths and sizes of commit files to read after the published log (`log_tail`)
	std::optional<Value> log_tail;
	std::optional<int64_t> max_catalog_version;
	//! A snapshot of the table to resolve the new one from incrementally
	std::shared_ptr<DeltaTable> previous;
};

std::shared_ptr<DeltaTable> LoadTable(Context &context, const std::string &path, const SnapshotOptions &options);
//! The version a table was at, at a timestamp
uint64_t ResolveTimestamp(Context &context, const DeltaTable &head, int64_t timestamp_ms);
//! Refuses a timestamp after the transaction started: the table may not have reached it
void RejectFutureTimestamp(Context &context, int64_t timestamp_ms);

//! The kernel schema of a table, as columns
std::vector<DeltaColumn> VisitSchema(ffi::SharedExternEngine *engine, ffi::SharedSchema *schema,
                                     ColumnMappingMode mode);

//! A literal or expression of a kernel expression tree, for partition values and tests
struct KernelExpression {
	std::string kind;
	std::optional<Value> literal;
	std::string name;
	bool keep_input = false;
	bool optional = false;
	std::vector<KernelExpression> children;
	std::string ToString() const;
};
std::vector<KernelExpression> VisitKernelExpression(Factory &factory, const ffi::Expression *expression);
std::vector<KernelExpression> VisitKernelExpression(Factory &factory, ffi::SharedExpression *expression);
std::vector<KernelExpression> VisitKernelPredicate(Factory &factory, ffi::SharedPredicate *predicate);

//! A filter the scan hands to the kernel to skip files: a comparison of a column path with a constant, a NULL check,
//! or AND/OR of filters
struct DeltaFilter {
	enum class Kind : uint8_t { COMPARE, IS_NULL, IS_NOT_NULL, AND, OR, IN };
	Kind kind;
	std::vector<std::string> column_path;
	//! "=", "<", "<=", ">", ">=", "<>"
	std::string comparison;
	std::vector<Value> constants;
	std::vector<DeltaFilter> children;
	std::string ToString() const;
};

//===--------------------------------------------------------------------===//
// Scan
//===--------------------------------------------------------------------===//
struct DeltaScanOptions {
	bool pushdown_partition_info = true;
	//! none, all, constant_only or dynamic_only
	std::string pushdown_filters = "all";
	bool filename = false;
	std::string filename_column;
	bool file_row_number = false;
};

//! The bind data of a scan: the snapshot and the filters the optimizer offered
struct DeltaScanData {
	std::shared_ptr<DeltaTable> table;
	DeltaScanOptions options;
	std::vector<DeltaFilter> filters;
	//! The top-level columns of the reader, in schema order
	std::vector<std::string> reader_columns;
};

TableFunction MakeScanFunction(Factory &factory, const std::string &name);
void BindScan(TableFunction::BindInput &input, std::shared_ptr<DeltaTable> table, const DeltaScanOptions &options);
void BindScan(VirtualTableEntry::ScanBindInput &input, std::shared_ptr<DeltaTable> table,
              const DeltaScanOptions &options);
void RegisterScanFunctions(Extension &extension, Factory &factory);
//! The data files of a snapshot, as the kernel lists them
struct DeltaDataFileInfo {
	std::string path;
	int64_t size = 0;
	int64_t modification_time = 0;
	std::optional<uint64_t> num_records;
	bool has_deletion_vector = false;
	uint64_t deleted_rows = 0;
	std::vector<std::pair<std::string, std::optional<std::string>>> partition_values;
};
std::vector<DeltaDataFileInfo> ListDataFiles(Context &context, const DeltaTable &table);

//===--------------------------------------------------------------------===//
// Writes
//===--------------------------------------------------------------------===//
//! Where and how an insert writes the files of a table
struct WriteTarget {
	//! The table root, as the kernel names it (with a trailing slash)
	std::string path;
	std::string table_name;
	//! The columns as the files name them: physical names and field ids when column mapped
	std::vector<DeltaColumn> columns;
	bool mapped = false;
	//! The logical names of the partition columns
	std::vector<std::string> partition_columns;
	bool write_partition_columns = true;
	bool variant_shredding = false;
	std::vector<StringWidthBound> width_bounds;
};
//! The write target of a snapshot of a table
WriteTarget MakeWriteTarget(const DeltaTable &table, const std::string &name);
//! Refuses an insert into a table DuckDB cannot write correctly
//! `catalog_commits`: the table is written through the parent catalog, which may own its commits
void CheckInsertable(const DeltaTable &table, const std::string &name, bool catalog_commits = false);
//! A committer of the parent catalog for `table_id`: its commits after version 0 call back with `transaction`, the
//! DeltaTransaction that commits (null for a create, whose version 0 never calls back)
ffi::MutableCommitter *MakeCatalogCommitter(const std::string &table_id, ffi::NullableCvoid transaction);
//! Declares the parquet write stage of an insert into the target
void PlanDeltaWrite(ModifyPlanInput &input, const WriteTarget &target);
//! A file an insert wrote, as its add action records it
struct DeltaAddedFile {
	//! Relative to the table root, URI-encoded
	std::string path;
	std::vector<std::pair<std::string, std::optional<std::string>>> partition_values;
	int64_t size = 0;
	int64_t modification_time = 0;
	uint64_t row_count = 0;
	//! Statistics by column path (written names), then by name
	std::vector<std::pair<std::vector<std::string>, std::map<std::string, std::string>>> statistics;
	//! The absolute path the file was written to, to remove it again on rollback
	std::string full_path;
};
//! Removes the files a failed write left, then each of their directories below the table's root while it is empty
void RemoveWrittenFiles(Context &context, const std::vector<std::string> &files, const WriteTarget &target);
//! The files of a batch of the write stage; checks NOT NULL columns
std::vector<DeltaAddedFile> CollectWrittenFiles(VirtualTableModification::SinkInput &input, const WriteTarget &target);
//! The same of files written otherwise, with the partition_keys MAP of each (as RETURN_STATS gives it), if any
std::vector<DeltaAddedFile> CollectWrittenFiles(Context &context,
                                                const std::vector<VirtualTableModification::WrittenFile> &files,
                                                const std::vector<Value> &partition_maps, const WriteTarget &target);
//! The add actions of the files, as kernel engine data
std::vector<ffi::ExclusiveEngineData *> MakeAddFilesData(Context &context, const WriteTarget &target,
                                                         const std::vector<DeltaAddedFile> &files);
//! Whether a Delta table (a `_delta_log`) exists at the path
bool DeltaTableExistsAt(Context &context, const std::string &path);
//! Whether a create must refuse the path: a local `_delta_log` directory, even an empty one, or a remote log file
bool DeltaLogExistsAt(Context &context, const std::string &path);
//! A kernel create-table transaction, from its build to its commit
class CreateTableTransaction {
public:
	struct Request {
		std::string path;
		std::vector<std::pair<std::string, LogicalType>> columns;
		std::vector<std::string> partition_columns;
		std::vector<std::pair<std::string, std::string>> properties;
		bool data_change = false;
		//! When set, version 0 goes through the committer of the parent catalog that owns this table id
		std::string catalog_table_id;
	};
	CreateTableTransaction(Context &context, Request request);
	~CreateTableTransaction();
	//! The write target of the new table: physical names and field ids from the kernel's write context
	WriteTarget GetWriteTarget(const std::string &table_name);
	void AddFiles(const std::vector<ffi::ExclusiveEngineData *> &data);
	uint64_t Commit(Context &context);

	Request request;
	std::shared_ptr<KernelEngine> engine;
	idx_t added_files = 0;

private:
	ffi::ExclusiveCreateTableTransaction *transaction = nullptr;
};
//! Refuses a column type Delta cannot store, for CREATE TABLE (AS)
void CheckCreatableColumn(const std::string &statement, const std::string &name, const LogicalType &type,
                          const std::string &hint);
//! The partition columns of a new table, checked against its columns
std::vector<std::string> ResolvePartitionColumns(const std::vector<std::pair<std::string, LogicalType>> &columns,
                                                 const std::vector<std::string> &keys, const std::string &statement,
                                                 const std::string &clause = "PARTITIONED BY");

//===--------------------------------------------------------------------===//
// Catalog
//===--------------------------------------------------------------------===//
void RegisterCatalog(Extension &extension, Factory &factory);
//! COPY ... TO ... (FORMAT delta): creates a new Delta table at the path
void RegisterCopyFunction(Extension &extension, Factory &factory);
//! The known spelling of a delta.* table property key, compared case-insensitively, or empty
std::string FindDeltaPropertyKey(const std::string &key);
//! Refuses a delta.* key that is misspelled or unknown
void CheckDeltaPropertyKey(const std::string &key, const std::string &statement);
//! The delta.* table property keys Delta knows
std::vector<std::string> KnownDeltaPropertyKeys();
//! The app id version of the table of an attached Delta database, as the transaction sees it
std::optional<uint64_t> GetAppVersion(Context &context, const std::string &name, const std::string &app_id);
//! Records an app id version for the transaction to commit with its inserts
void SetAppVersion(Context &context, const std::string &name, const std::string &app_id, uint64_t new_version,
                   std::optional<uint64_t> expected_version);
void RegisterFunctions(Extension &extension, Factory &factory);
void RegisterIntervalTypes(Extension &extension, Factory &factory);
//! Whether a type (SQL) is one of the Delta interval kinds
bool IsDeltaIntervalType(const std::string &type);
//! A new random UUID (v4) as text
std::string GenerateUUID();

} // namespace delta_v2
