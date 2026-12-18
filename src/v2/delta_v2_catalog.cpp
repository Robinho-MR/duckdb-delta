#include "delta_v2.hpp"

#include <algorithm>

namespace delta_v2 {

namespace {

constexpr const char *MAIN_SCHEMA = "main";

class DeltaDatabase;
class DeltaSchema;
class DeltaTableEntry;

Exception CatalogError(const std::string &message) {
	return Exception(DUCKDB_V2_ERROR_DATABASE_CATALOG, message);
}

//! The epoch milliseconds of a timestamp value, read in the session's time zone when it has none
int64_t TimestampMs(Context &context, const Value &value) {
	// cast in the session, which reads a naive timestamp in its time zone; the connection has settings of its own
	auto &factory = context.GetFactory();
	auto instant = value.Cast(factory, factory.ParseType("TIMESTAMPTZ"));
	if (instant.IsNull() || Lower(instant.ToText()).find("infinity") != std::string::npos) {
		throw InvalidInputException("Delta time travel requires a finite timestamp");
	}
	auto rows = QueryInTransaction(context, "SELECT epoch_ms(" + instant.ToSQLString() + ")");
	if (rows.empty() || rows[0].empty() || rows[0][0].IsNull()) {
		throw InvalidInputException("Delta time travel requires a finite timestamp");
	}
	return rows[0][0].Get<int64_t>();
}

struct AppVersion {
	std::string app_id;
	uint64_t new_version;
	std::optional<uint64_t> expected_version;
};

//! A transaction: the snapshot it reads, and the files and app versions it commits
class DeltaTransaction : public VirtualCatalogTransaction {
public:
	DeltaTransaction(DeltaDatabase &database, int64_t start_ms) : database(database), start_ms(start_ms) {
	}
	~DeltaTransaction() override {
		FreeKernelTransaction();
	}

	void Commit(Context &context) override;
	void Rollback(Context &context) override {
		FreeKernelTransaction();
		pending_create.reset();
		CleanUpFiles(context);
	}

	//! Adds files to the kernel transaction, which it builds on the snapshot of the first insert
	void Append(Context &context, const std::shared_ptr<DeltaTable> &table, const WriteTarget &target,
	            const std::vector<DeltaAddedFile> &files);
	bool HasAppends() {
		std::lock_guard<std::mutex> guard(lock);
		return appended > 0;
	}
	void CleanUpFiles(Context &context) {
		for (auto &file : written_files) {
			try {
				context.GetFileSystem().Remove(file);
			} catch (std::exception &) {
			}
		}
		written_files.clear();
	}
	void FreeKernelTransaction() {
		if (kernel_transaction) {
			ffi::free_update_table_txn(kernel_transaction);
			kernel_transaction = nullptr;
		}
	}

	DeltaDatabase &database;
	int64_t start_ms;
	std::mutex lock;
	//! The latest snapshot as the transaction first saw it
	std::shared_ptr<DeltaTable> table;
	//! The versions of the timestamps of AT clauses, as the transaction resolved them
	std::map<int64_t, uint64_t> timestamp_versions;
	std::shared_ptr<DeltaTable> write_table;
	ffi::ExclusiveUpdateTableTransaction *kernel_transaction = nullptr;
	idx_t appended = 0;
	std::vector<std::string> written_files;
	std::vector<AppVersion> app_versions;
	//! The table a CREATE TABLE ... AS creates, committed by the insert
	std::unique_ptr<CreateTableTransaction> pending_create;
	WriteTarget create_target;
};

struct AttachOptions {
	bool pin_snapshot = false;
	DeltaScanOptions scan;
	std::optional<uint64_t> version;
	std::optional<int64_t> timestamp_ms;
	std::string internal_table_name;
	bool child_catalog_mode = false;
	std::string parent_catalog;
	std::string parent_catalog_schema;
	std::optional<Value> log_tail;
	std::optional<int64_t> max_catalog_version;
	std::string unity_table_id;
};

class DeltaTableEntry : public VirtualTableEntry {
public:
	DeltaTableEntry(VirtualSchemaEntry &schema, const VirtualTableInfo &info, std::shared_ptr<DeltaTable> table_p,
	                std::optional<WriteTarget> create_target_p = std::nullopt)
	    : VirtualTableEntry(schema, info), table(std::move(table_p)), create_target(std::move(create_target_p)) {
	}

	void BindScan(ScanBindInput &input) override;
	void PlanModification(ModifyPlanInput &input) override;
	std::unique_ptr<VirtualTableModification> BeginModification(ModifyBeginInput &input) override;

	DeltaDatabase &GetDeltaDatabase();

	std::shared_ptr<DeltaTable> table;
	//! For the entry of a table a CREATE TABLE ... AS creates: where its insert writes
	std::optional<WriteTarget> create_target;
};

class DeltaSchema : public VirtualSchemaEntry {
public:
	DeltaSchema(DeltaDatabase &database, const std::string &name);

	VirtualCatalogEntry *FindTable(TableFindInput &input) override;
	void ListTables(TableListInput &input) override;
	VirtualTableEntry &CreateTable(TableCreateInput &input) override;
	void PlanCreateTableAs(ModifyPlanInput &input) override;
	void DropTable(VirtualTableEntry &, TableDropInput &) override {
		throw NotImplementedException(
		    "Delta tables do not support dropping, so they do not support CREATE OR REPLACE TABLE either");
	}
	void AlterTable(VirtualTableEntry &, TableAlterInput &) override {
		throw NotImplementedException("Delta tables do not support altering");
	}

	DeltaDatabase &GetDeltaDatabase() {
		return GetDatabase().Cast<DeltaDatabase>();
	}
	//! The entry of a snapshot; entries live as long as the database
	DeltaTableEntry &GetEntry(Context &context, const std::shared_ptr<DeltaTable> &table);
	DeltaTableEntry &GetCreateEntry(Context &context, const WriteTarget &target);

private:
	std::mutex lock;
	std::map<uint64_t, std::unique_ptr<DeltaTableEntry>> entries;
	std::vector<std::unique_ptr<DeltaTableEntry>> create_entries;
};

class DeltaDatabase : public VirtualDatabase {
public:
	explicit DeltaDatabase(VirtualCatalog::AttachInput &input);

	std::unique_ptr<VirtualCatalogTransaction> BeginTransaction(BeginTransactionInput &input) override {
		return std::make_unique<DeltaTransaction>(*this, input.GetStartTime().micros / 1000);
	}
	VirtualSchemaEntry *FindSchema(SchemaFindInput &input) override {
		auto name = Lower(std::string(input.GetName()));
		if (name.empty() || name == MAIN_SCHEMA) {
			return schema.get();
		}
		return nullptr;
	}
	void ListSchemas(SchemaListInput &input) override {
		input.Add(*schema);
	}
	VirtualSchemaEntry &CreateSchema(SchemaCreateInput &) override {
		throw BinderException("Delta tables do not support creating new schemas");
	}
	void DropSchema(VirtualSchemaEntry &, SchemaDropInput &) override {
		throw BinderException("Delta tables do not support dropping schemas");
	}
	void Checkpoint(Context &context, bool force) override;
	uint64_t GetDatabaseSize(DatabaseSizeInput &) override {
		return 0;
	}

	bool IsTableName(const std::string &name) const {
		return name == table_name || name == database_name || Lower(name) == Lower(table_name) ||
		       Lower(name) == Lower(database_name);
	}
	//! The snapshot a lookup in the transaction sees, or null when there is no table at the path
	std::shared_ptr<DeltaTable> GetTable(Context &context, DeltaTransaction &transaction, const AtClause *at_clause);
	//! The latest snapshot, resolved from the cached one
	std::shared_ptr<DeltaTable> LoadLatest(Context &context);
	std::shared_ptr<DeltaTable> LoadVersion(Context &context, uint64_t version);
	SnapshotOptions BaseOptions(Factory &factory) const {
		SnapshotOptions result;
		if (options.log_tail) {
			result.log_tail = CopyValue(factory, *options.log_tail);
		}
		result.max_catalog_version = options.max_catalog_version;
		return result;
	}

	std::string path;
	std::string database_name;
	std::string table_name;
	AttachOptions options;
	bool read_only = false;
	std::unique_ptr<DeltaSchema> schema;
	VirtualScanFunction scan_function;

private:
	std::mutex lock;
	std::shared_ptr<DeltaTable> cached;
	std::map<uint64_t, std::shared_ptr<DeltaTable>> versions;
};

DeltaSchema::DeltaSchema(DeltaDatabase &database, const std::string &name) : VirtualSchemaEntry(database, name) {
}

//===--------------------------------------------------------------------===//
// The database
//===--------------------------------------------------------------------===//
bool OptionBool(Factory &factory, const Value &value) {
	return !value.IsNull() && value.Cast(factory, factory.ParseType("BOOLEAN")).Get<bool>();
}

DeltaDatabase::DeltaDatabase(VirtualCatalog::AttachInput &input)
    : VirtualDatabase(input), path(input.GetPath()), database_name(input.GetName()),
      scan_function(*this, MakeScanFunction(input.GetContext().GetFactory(), "delta_scan")) {
	auto &context = input.GetContext();
	auto &factory = context.GetFactory();
	table_name = database_name;
	read_only = input.IsReadOnly();
	auto text = [&](const char *name) -> std::optional<std::string> {
		auto value = input.GetOption(name);
		if (!value || value->IsNull()) {
			return std::nullopt;
		}
		return value->ToText();
	};
	if (auto value = input.GetOption("pin_snapshot")) {
		options.pin_snapshot = OptionBool(factory, *value);
	}
	if (auto value = input.GetOption("pushdown_partition_info")) {
		options.scan.pushdown_partition_info = OptionBool(factory, *value);
	}
	if (auto value = text("pushdown_filters")) {
		auto mode = Lower(*value);
		if (mode != "none" && mode != "all" && mode != "constant_only" && mode != "dynamic_only") {
			throw InvalidInputException("Unknown Filter pushdown mode: " + *value);
		}
		options.scan.pushdown_filters = mode;
	}
	auto version = input.GetOption("version");
	auto timestamp = input.GetOption("timestamp");
	if (version && timestamp) {
		throw InvalidInputException("ATTACH: 'version' and 'timestamp' are mutually exclusive");
	}
	if (version) {
		options.version = version->Cast(factory, factory.ParseType("UBIGINT")).Get<uint64_t>();
		options.pin_snapshot = true;
		read_only = true;
	}
	if (timestamp) {
		options.timestamp_ms = TimestampMs(context, *timestamp);
		RejectFutureTimestamp(context, *options.timestamp_ms);
		options.pin_snapshot = true;
		read_only = true;
	}
	if (auto value = text("internal_table_name")) {
		options.internal_table_name = *value;
		table_name = *value;
	}
	if (auto value = input.GetOption("child_catalog_mode")) {
		options.child_catalog_mode = OptionBool(factory, *value);
	}
	if (auto value = text("parent_catalog")) {
		options.parent_catalog = *value;
	}
	if (auto value = text("parent_catalog_schema")) {
		options.parent_catalog_schema = *value;
	}
	if (auto value = input.GetOption("parent_commit")) {
		if (OptionBool(factory, *value)) {
			throw NotImplementedException("ATTACH (TYPE delta, PARENT_COMMIT) is not supported on the stable C++ API "
			                              "yet: commits through a parent catalog need the catalog's commit function");
		}
	}
	if (auto value = input.GetOption("log_tail")) {
		if (!value->IsNull()) {
			options.log_tail = std::move(*value);
		}
	}
	if (auto value = input.GetOption("max_catalog_version")) {
		if (!value->IsNull()) {
			options.max_catalog_version = value->Cast(factory, factory.ParseType("BIGINT")).Get<int64_t>();
		}
	}
	if (auto value = text("unity_table_id")) {
		options.unity_table_id = *value;
	}
	if (read_only && !input.IsReadOnly()) {
		input.SetReadOnly();
	}
	schema = std::make_unique<DeltaSchema>(*this, MAIN_SCHEMA);
	input.SetDefaultSchema(MAIN_SCHEMA);
	input.SetDefaultTable(MAIN_SCHEMA, table_name);
}

std::shared_ptr<DeltaTable> DeltaDatabase::LoadLatest(Context &context) {
	std::shared_ptr<DeltaTable> previous;
	{
		std::lock_guard<std::mutex> guard(lock);
		previous = cached;
	}
	auto snapshot_options = BaseOptions(context.GetFactory());
	snapshot_options.previous = previous;
	auto table = LoadTable(context, path, snapshot_options);
	std::lock_guard<std::mutex> guard(lock);
	if (!cached || cached->version <= table->version) {
		cached = table;
	}
	return table;
}

std::shared_ptr<DeltaTable> DeltaDatabase::LoadVersion(Context &context, uint64_t version) {
	{
		std::lock_guard<std::mutex> guard(lock);
		auto entry = versions.find(version);
		if (entry != versions.end()) {
			return entry->second;
		}
	}
	auto snapshot_options = BaseOptions(context.GetFactory());
	snapshot_options.time_travel.version = version;
	auto table = LoadTable(context, path, snapshot_options);
	std::lock_guard<std::mutex> guard(lock);
	versions.emplace(version, table);
	return table;
}

std::shared_ptr<DeltaTable> DeltaDatabase::GetTable(Context &context, DeltaTransaction &transaction,
                                                    const AtClause *at_clause) {
	std::optional<uint64_t> version;
	{
		std::lock_guard<std::mutex> guard(lock);
		version = options.version;
	}
	if (!version && options.timestamp_ms) {
		// an attached timestamp binds to a version on first use
		auto head = LoadLatest(context);
		version = ResolveTimestamp(context, *head, *options.timestamp_ms);
		std::lock_guard<std::mutex> guard(lock);
		options.version = version;
	}
	if (at_clause) {
		auto unit = Lower(std::string(at_clause->GetUnit()));
		auto value = at_clause->GetValue();
		auto &factory = context.GetFactory();
		if (unit == "version") {
			version = value.Cast(factory, factory.ParseType("UBIGINT")).Get<uint64_t>();
		} else if (unit == "timestamp") {
			// overrides the attached version or timestamp
			version.reset();
			auto timestamp_ms = TimestampMs(context, value);
			std::lock_guard<std::mutex> guard(transaction.lock);
			auto entry = transaction.timestamp_versions.find(timestamp_ms);
			if (entry != transaction.timestamp_versions.end()) {
				version = entry->second;
				DeltaLog(context, LogLevel::LOG_DEBUG, "delta.TimeTravel",
				         "Timestamp " + FormatTimestamp(timestamp_ms * 1000) + " reuses version " +
				             std::to_string(*version) + ", resolved earlier in this transaction, for '" +
				             ToDeltaPath(context, path) + "'");
			}
			if (!version) {
				RejectFutureTimestamp(context, timestamp_ms);
				if (!transaction.table) {
					// later plain reads of the transaction see the snapshot the timestamp resolved against
					transaction.table = LoadLatest(context);
				}
				auto head = transaction.table;
				version = ResolveTimestamp(context, *head, timestamp_ms);
				transaction.timestamp_versions[timestamp_ms] = *version;
			}
		} else {
			throw InvalidConfigurationException(
			    "Delta tables only support at_clause with unit 'version' or 'timestamp'");
		}
	}
	{
		std::lock_guard<std::mutex> guard(lock);
		if (!cached && !DeltaTableExistsAt(context, path)) {
			return nullptr;
		}
	}
	if (version) {
		return LoadVersion(context, *version);
	}
	if (options.pin_snapshot) {
		{
			std::lock_guard<std::mutex> guard(lock);
			if (cached) {
				return cached;
			}
		}
		return LoadLatest(context);
	}
	{
		std::lock_guard<std::mutex> guard(transaction.lock);
		if (transaction.table) {
			return transaction.table;
		}
	}
	auto table = LoadLatest(context);
	std::lock_guard<std::mutex> guard(transaction.lock);
	if (!transaction.table) {
		transaction.table = table;
	}
	return transaction.table;
}

void DeltaDatabase::Checkpoint(Context &context, bool) {
	if (!DeltaTableExistsAt(context, path)) {
		return;
	}
	auto table = LoadLatest(context);
	auto result = Unpack(ffi::checkpoint_snapshot(table->snapshot->snapshot, table->engine->engine, nullptr));
	if (result.tag == ffi::FfiCheckpointWriteResult::Tag::FfiCheckpointWriteResultWritten) {
		ffi::free_snapshot(result.written._0);
	} else {
		ffi::free_snapshot(result.already_exists._0);
	}
}

//===--------------------------------------------------------------------===//
// Transactions
//===--------------------------------------------------------------------===//
void DeltaTransaction::Append(Context &context, const std::shared_ptr<DeltaTable> &table, const WriteTarget &target,
                              const std::vector<DeltaAddedFile> &files) {
	std::lock_guard<std::mutex> guard(lock);
	for (auto &file : files) {
		written_files.push_back(file.full_path);
	}
	if (!kernel_transaction) {
		if (database.read_only) {
			throw InvalidInputException("Can not append to a read only table");
		}
		const std::string engine_info = "DuckDB";
		auto builder = Unpack(ffi::new_update_table_txn_builder(
		    table->snapshot->snapshot, ffi::KernelUpdateTableOperation::KernelUpdateTableOperationWrite,
		    ToDeltaString(engine_info), true, table->engine->engine));
		kernel_transaction = Unpack(ffi::update_table_txn_builder_build(builder, table->engine->engine));
		write_table = table;
	} else if (write_table.get() != table.get() && write_table->version != table->version) {
		throw NotImplementedException("A Delta transaction can only write to one snapshot of a table");
	}
	auto data = MakeAddFilesData(context, target, files);
	for (auto entry : data) {
		ffi::update_table_txn_add_files(kernel_transaction, entry);
	}
	appended += files.size();
}

void DeltaTransaction::Commit(Context &context) {
	pending_create.reset();
	if (!kernel_transaction) {
		return;
	}
	if (appended == 0) {
		FreeKernelTransaction();
		return;
	}
	try {
		auto engine = write_table->engine->engine;
		for (auto &app_version : app_versions) {
			auto result =
			    ffi::get_app_id_version(write_table->snapshot->snapshot, ToDeltaString(app_version.app_id), engine);
			bool has_error = false;
			std::string found;
			if (result.tag == ffi::ExternResult<ffi::OptionalValue<int64_t>>::Tag::Err) {
				try {
					ThrowKernelError(result.err._0);
				} catch (std::exception &) {
				}
				has_error = app_version.expected_version.has_value();
				found = "ERROR";
			} else {
				std::optional<uint64_t> actual;
				if (result.ok._0.tag == ffi::OptionalValue<int64_t>::Tag::Some) {
					actual = static_cast<uint64_t>(result.ok._0.some._0);
				}
				has_error = actual != app_version.expected_version;
				found = actual ? std::to_string(*actual) : "NULL";
			}
			if (has_error) {
				auto expected =
				    app_version.expected_version ? std::to_string(*app_version.expected_version) : std::string("NULL");
				throw Exception(DUCKDB_V2_ERROR_DATABASE_TRANSACTION,
				                "DeltaTransaction version for app_id '" + app_version.app_id +
				                    "' did not match the expected previous version of '" + expected + "' (found: '" +
				                    found + "')");
			}
			auto txn = kernel_transaction;
			kernel_transaction = nullptr;
			kernel_transaction = Unpack(ffi::update_table_txn_with_transaction_id(
			    txn, ToDeltaString(app_version.app_id), static_cast<int64_t>(app_version.new_version), engine));
		}
		DeltaLog(context, LogLevel::LOG_DEBUG, "delta.Commit", "Committing " + write_table->path);
		auto txn = kernel_transaction;
		kernel_transaction = nullptr;
		auto committed = Unpack(ffi::update_table_txn_commit(txn, engine));
		ffi::free_committed_transaction(committed);
		written_files.clear();
	} catch (std::exception &ex) {
		std::string message = ex.what();
		try {
			CleanUpFiles(context);
		} catch (std::exception &cleanup) {
			throw IOException("Multiple exceptions happened. Firstly, the DeltaTransaction failed to commit with '" +
			                  message +
			                  "'. Secondly, DuckDB failed to clean up the files produced by this "
			                  "transaction, with: '" +
			                  cleanup.what() + "'");
		}
		throw;
	}
}

//===--------------------------------------------------------------------===//
// The table
//===--------------------------------------------------------------------===//
class DeltaInsert : public VirtualTableModification {
public:
	DeltaInsert(DeltaTableEntry &entry, WriteTarget target) : entry(entry), target(std::move(target)) {
	}

	void Sink(SinkInput &input) override {
		auto written = CollectWrittenFiles(input, target);
		std::lock_guard<std::mutex> guard(lock);
		for (auto &file : written) {
			files.push_back(std::move(file));
		}
	}

	void Finalize(FinalizeInput &input) override {
		auto &context = input.GetContext();
		auto &transaction = input.GetTransaction().Cast<DeltaTransaction>();
		if (entry.create_target) {
			if (!transaction.pending_create) {
				throw InternalException("A Delta CREATE TABLE AS has no create transaction");
			}
			auto &create = *transaction.pending_create;
			for (auto &file : files) {
				transaction.written_files.push_back(file.full_path);
			}
			create.AddFiles(MakeAddFilesData(context, target, files));
			try {
				create.Commit(context);
			} catch (std::exception &ex) {
				std::string message = ex.what();
				bool taken = false;
				try {
					taken = DeltaTableExistsAt(context, create.request.path);
				} catch (...) {
				}
				transaction.CleanUpFiles(context);
				if (taken) {
					throw CatalogError("Delta CREATE TABLE AS creates a new Delta table, but '" + create.request.path +
					                   "' already holds one, created while this statement ran: choose another path (" +
					                   message + ")");
				}
				throw;
			}
			transaction.written_files.clear();
			transaction.pending_create.reset();
			std::lock_guard<std::mutex> guard(transaction.lock);
			transaction.table = nullptr;
			return;
		}
		if (files.empty()) {
			return;
		}
		transaction.Append(context, entry.table, target, files);
	}

private:
	DeltaTableEntry &entry;
	WriteTarget target;
	std::mutex lock;
	std::vector<DeltaAddedFile> files;
};

DeltaDatabase &DeltaTableEntry::GetDeltaDatabase() {
	return GetSchema().GetDatabase().Cast<DeltaDatabase>();
}

void DeltaTableEntry::BindScan(ScanBindInput &input) {
	if (!table) {
		throw CatalogError("Table with name " + std::string(GetName()) + " does not exist!");
	}
	auto &transaction = input.GetTransaction().Cast<DeltaTransaction>();
	if (transaction.HasAppends()) {
		throw CatalogError("Scanning a table with uncommitted writes is not supported");
	}
	delta_v2::BindScan(input, table, GetDeltaDatabase().options.scan);
}

void DeltaTableEntry::PlanModification(ModifyPlanInput &input) {
	auto &database = GetDeltaDatabase();
	if (database.options.pin_snapshot && !database.read_only) {
		throw NotImplementedException("INSERT into a Delta table attached with PIN_SNAPSHOT is not supported: "
		                              "attach it without PIN_SNAPSHOT to write to it");
	}
	if (database.read_only) {
		throw InvalidInputException("Can not append to a read only table");
	}
	auto name = std::string(GetName());
	CheckInsertable(*table, name);
	PlanDeltaWrite(input, MakeWriteTarget(*table, name));
}

std::unique_ptr<VirtualTableModification> DeltaTableEntry::BeginModification(ModifyBeginInput &input) {
	if (input.GetKind() == Modification::DELETE_ROWS) {
		throw NotImplementedException("DeltaCatalog PlanDelete");
	}
	if (input.GetKind() == Modification::UPDATE_ROWS) {
		throw NotImplementedException("DeltaCatalog PlanUpdate");
	}
	if (input.IsReturning()) {
		throw BinderException("RETURNING clause not yet supported for insertion into Delta table");
	}
	if (!input.WritesFiles()) {
		throw InternalException("An insert into the Delta table '" + std::string(GetName()) +
		                        "' was planned without a write stage");
	}
	if (create_target) {
		return std::make_unique<DeltaInsert>(*this, *create_target);
	}
	return std::make_unique<DeltaInsert>(*this, MakeWriteTarget(*table, std::string(GetName())));
}

//===--------------------------------------------------------------------===//
// The schema
//===--------------------------------------------------------------------===//
VirtualTableInfo MakeTableInfo(Context &context, const std::string &name, const std::vector<DeltaColumn> &columns,
                               const VirtualScanFunction &scan_function) {
	auto &factory = context.GetFactory();
	VirtualTableInfo info(name);
	for (idx_t i = 0; i < columns.size(); i++) {
		info.AddColumn(columns[i].name, factory.ParseType(columns[i].type));
		if (!columns[i].nullable) {
			info.SetColumnNotNull(i);
		}
	}
	info.SetScanFunction(scan_function);
	return info;
}

DeltaTableEntry &DeltaSchema::GetEntry(Context &context, const std::shared_ptr<DeltaTable> &table) {
	auto &database = GetDeltaDatabase();
	std::lock_guard<std::mutex> guard(lock);
	auto entry = entries.find(table->version);
	if (entry != entries.end() && entry->second->table->path == table->path) {
		return *entry->second;
	}
	auto info = MakeTableInfo(context, database.table_name, table->columns, database.scan_function);
	auto result = std::make_unique<DeltaTableEntry>(*this, info, table);
	auto &ref = *result;
	entries[table->version] = std::move(result);
	return ref;
}

DeltaTableEntry &DeltaSchema::GetCreateEntry(Context &context, const WriteTarget &target) {
	auto &database = GetDeltaDatabase();
	auto info = MakeTableInfo(context, database.table_name, target.columns, database.scan_function);
	auto result = std::make_unique<DeltaTableEntry>(*this, info, nullptr, target);
	auto &ref = *result;
	std::lock_guard<std::mutex> guard(lock);
	create_entries.push_back(std::move(result));
	return ref;
}

VirtualCatalogEntry *DeltaSchema::FindTable(TableFindInput &input) {
	auto &database = GetDeltaDatabase();
	if (!database.IsTableName(std::string(input.GetName()))) {
		return nullptr;
	}
	auto &context = input.GetContext();
	auto &transaction = input.GetTransaction().Cast<DeltaTransaction>();
	auto table = database.GetTable(context, transaction, input.GetAtClause());
	if (!table) {
		return nullptr;
	}
	return &GetEntry(context, table);
}

void DeltaSchema::ListTables(TableListInput &input) {
	if (input.GetKind() != TableListInput::Kind::TABLE) {
		return;
	}
	auto &context = input.GetContext();
	auto &transaction = input.GetTransaction().Cast<DeltaTransaction>();
	auto table = GetDeltaDatabase().GetTable(context, transaction, nullptr);
	if (table) {
		input.Add(GetEntry(context, table));
	}
}

struct CreateOptions {
	std::vector<std::pair<std::string, std::string>> properties;
};

CreateOptions ParseCreateOptions(Context &context, const std::vector<std::pair<std::string, Value>> &options,
                                 const std::string &target, const std::string &statement) {
	CreateOptions result;
	bool has_location = false;
	for (auto &option : options) {
		if (option.second.IsNull()) {
			throw BinderException("NULL is not a valid value for Delta CREATE TABLE option '" + option.first + "'");
		}
		auto key = option.first;
		auto value = option.second.ToText();
		if (Lower(key) == "path") {
			throw BinderException(statement + " names the destination with 'location', not 'path'");
		}
		if (Lower(key) == "location") {
			if (has_location) {
				throw BinderException(statement + ": 'location' is given twice");
			}
			has_location = true;
			if (ToDeltaPath(context, value) != ToDeltaPath(context, target)) {
				throw NotImplementedException(statement + " can only create a table at the attached path ('" + target +
				                              "'), not at '" + value + "'");
			}
			continue;
		}
		result.properties.emplace_back(key, value);
	}
	std::sort(result.properties.begin(), result.properties.end());
	return result;
}

void CheckCreateTable(DeltaDatabase &database, const std::string &statement) {
	if (database.read_only) {
		throw InvalidInputException("Can not create a table in a read only Delta catalog");
	}
	(void)statement;
}

VirtualTableEntry &DeltaSchema::CreateTable(TableCreateInput &input) {
	auto &context = input.GetContext();
	auto &database = GetDeltaDatabase();
	auto &transaction = input.GetTransaction().Cast<DeltaTransaction>();
	auto name = std::string(input.GetName());
	if (!database.IsTableName(name)) {
		throw NotImplementedException("Delta CREATE TABLE must use the attached name ('" + database.database_name +
		                              "'), found '" + name + "'");
	}
	if (transaction.pending_create) {
		// the table of a CREATE TABLE ... AS, which its insert commits
		return GetCreateEntry(context, transaction.create_target);
	}
	const std::string statement = "Delta CREATE TABLE";
	CheckCreateTable(database, statement);
	if (!input.GetKeys(TableClause::SORTED_BY).empty()) {
		throw CatalogError("SORTED BY is not supported for tables in a delta catalog");
	}
	CreateTableTransaction::Request request;
	request.path = database.path;
	for (idx_t i = 0; i < input.GetColumnCount(); i++) {
		auto column_name = std::string(input.GetColumnName(i));
		if (input.GetColumnGenerated(i)) {
			throw NotImplementedException("Delta CREATE TABLE does not support generated columns ('" + column_name +
			                              "')");
		}
		if (input.GetColumnDefault(i)) {
			throw NotImplementedException("Delta CREATE TABLE does not support DEFAULT values ('" + column_name + "')");
		}
		auto type = input.GetColumnType(i);
		CheckCreatableColumn(statement, column_name, type,
		                     "Declare the column as a type Delta can store, e.g. BIGINT or VARCHAR (in CREATE TABLE "
		                     "AS, cast it in the query, e.g. ::BIGINT).");
		request.columns.emplace_back(column_name, std::move(type));
	}
	for (idx_t i = 0; i < input.GetColumnCount(); i++) {
		if (input.IsColumnNotNull(i)) {
			throw NotImplementedException("Delta CREATE TABLE does not support NOT NULL constraints");
		}
	}
	if (input.GetConstraintCount() > 0) {
		throw NotImplementedException("Delta CREATE TABLE does not support constraints");
	}
	request.partition_columns =
	    ResolvePartitionColumns(request.columns, input.GetKeys(TableClause::PARTITIONED_BY), statement);
	request.properties = ParseCreateOptions(context, input.GetOptions(), database.path, statement).properties;
	request.data_change = false;
	if (DeltaTableExistsAt(context, database.path)) {
		throw CatalogError("Table with name \"" + name +
		                   "\" already exists! Delta tables cannot be replaced or "
		                   "dropped yet: use CREATE TABLE IF NOT EXISTS, or attach another path");
	}
	CreateTableTransaction create(context, std::move(request));
	create.Commit(context);
	{
		std::lock_guard<std::mutex> guard(transaction.lock);
		transaction.table = nullptr;
	}
	auto table = database.GetTable(context, transaction, nullptr);
	if (!table) {
		throw IOException("Delta CREATE TABLE committed the table at '" + database.path + "', but cannot read it");
	}
	return GetEntry(context, table);
}

void DeltaSchema::PlanCreateTableAs(ModifyPlanInput &input) {
	auto &context = input.GetContext();
	auto &database = GetDeltaDatabase();
	auto &transaction = input.GetTransaction().Cast<DeltaTransaction>();
	const std::string statement = "Delta CREATE TABLE AS";
	CheckCreateTable(database, statement);
	if (!input.GetKeys(TableClause::SORTED_BY).empty()) {
		throw CatalogError("SORTED BY is not supported for tables in a delta catalog");
	}
	CreateTableTransaction::Request request;
	request.path = database.path;
	for (idx_t i = 0; i < input.GetColumnCount(); i++) {
		auto column_name = std::string(input.GetColumnName(i));
		auto type = input.GetColumnType(i);
		CheckCreatableColumn(statement, column_name, type,
		                     "Cast the column in the query to a type Delta can store, e.g. ::BIGINT or ::VARCHAR.");
		request.columns.emplace_back(column_name, std::move(type));
	}
	request.partition_columns =
	    ResolvePartitionColumns(request.columns, input.GetKeys(TableClause::PARTITIONED_BY), statement);
	request.properties = ParseCreateOptions(context, input.GetOptions(), database.path, statement).properties;
	request.data_change = true;
	if (DeltaTableExistsAt(context, database.path)) {
		throw CatalogError(statement + " creates a new Delta table, but '" + database.path +
		                   "' already holds one: choose another path");
	}
	auto create = std::make_unique<CreateTableTransaction>(context, std::move(request));
	auto target = create->GetWriteTarget(database.table_name);
	PlanDeltaWrite(input, target);
	transaction.create_target = target;
	transaction.pending_create = std::move(create);
}

//===--------------------------------------------------------------------===//
// App id versions
//===--------------------------------------------------------------------===//
DeltaDatabase &FindDeltaDatabase(Context &context, const std::string &name) {
	auto database_name = name;
	auto dot = database_name.find('.');
	if (dot != std::string::npos) {
		database_name = database_name.substr(0, dot);
	}
	auto database = VirtualCatalog::FindDatabase(context, "delta", database_name);
	if (!database) {
		throw CatalogError("Table not found");
	}
	return database->Cast<DeltaDatabase>();
}

} // namespace

std::optional<uint64_t> GetAppVersion(Context &context, const std::string &name, const std::string &app_id) {
	auto &database = FindDeltaDatabase(context, name);
	auto &transaction = database.GetTransaction(context, false).Cast<DeltaTransaction>();
	auto table = database.GetTable(context, transaction, nullptr);
	if (!table) {
		throw CatalogError("Table not found");
	}
	auto result = ffi::get_app_id_version(table->snapshot->snapshot, ToDeltaString(app_id), table->engine->engine);
	if (result.tag == ffi::ExternResult<ffi::OptionalValue<int64_t>>::Tag::Err) {
		try {
			ThrowKernelError(result.err._0);
		} catch (std::exception &) {
		}
		return std::nullopt;
	}
	if (result.ok._0.tag == ffi::OptionalValue<int64_t>::Tag::None) {
		return std::nullopt;
	}
	return static_cast<uint64_t>(result.ok._0.some._0);
}

void SetAppVersion(Context &context, const std::string &name, const std::string &app_id, uint64_t new_version,
                   std::optional<uint64_t> expected_version) {
	auto &database = FindDeltaDatabase(context, name);
	auto &transaction = database.GetTransaction(context, true).Cast<DeltaTransaction>();
	std::lock_guard<std::mutex> guard(transaction.lock);
	for (auto &existing : transaction.app_versions) {
		if (existing.app_id == app_id) {
			return;
		}
	}
	transaction.app_versions.push_back({app_id, new_version, expected_version});
}

void RegisterCatalog(Extension &extension, Factory &factory) {
	auto catalog = VirtualCatalog::Create<DeltaDatabase>(factory, "delta");
	catalog.SetTimeTravel(true);
	catalog.SetTableClauseSupported(TableClause::PARTITIONED_BY)
	    .SetTableClauseSupported(TableClause::SORTED_BY)
	    .SetTableClauseSupported(TableClause::WITH_OPTIONS);
	extension.Register(catalog);
}

} // namespace delta_v2
