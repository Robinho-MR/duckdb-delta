#include "delta_v2.hpp"

#include <cstdio>

namespace delta_v2 {

namespace {

//===--------------------------------------------------------------------===//
// Functions returning a fixed set of rows from their bind
//===--------------------------------------------------------------------===//
struct RowsData {
	std::vector<std::vector<Value>> rows;
};

struct RowsState {
	idx_t next = 0;
};

void RowsInit(TableFunction::InitGlobalInput &input) {
	input.SetGlobalState<RowsState>();
}

void RowsExec(TableFunction::ExecInput &input) {
	auto &data = input.GetBindData<RowsData>();
	auto &state = input.GetGlobalState<RowsState>();
	auto chunk = input.GetOutputChunk();
	auto count = std::min<idx_t>(data.rows.size() - state.next, chunk.GetCapacity());
	for (idx_t column = 0; column < chunk.GetVectorCount(); column++) {
		auto vector = chunk.GetVector(column);
		vector.SetSize(count);
		for (idx_t row = 0; row < count; row++) {
			vector.SetValue(row, data.rows[state.next + row][column]);
		}
	}
	state.next += count;
}

std::string PathArgument(FunctionBindInput &input) {
	auto value = input.GetConstantArgument(0);
	if (value.IsNull()) {
		throw InvalidInputException("The Delta table path cannot be NULL");
	}
	return value.ToText();
}

std::optional<Value> NamedArgument(FunctionBindInput &input, const std::string &name) {
	for (idx_t i = 1; i < input.GetArgCount(); i++) {
		if (Lower(input.GetArgName(i)) == name) {
			auto value = input.GetConstantArgument(i);
			if (!value.IsNull()) {
				return value;
			}
		}
	}
	return std::nullopt;
}

std::shared_ptr<DeltaTable> LoadArgumentTable(FunctionBindInput &input) {
	SnapshotOptions options;
	if (auto version = NamedArgument(input, "version")) {
		options.time_travel.version = version->Get<uint64_t>();
	}
	return LoadTable(input.GetContext(), PathArgument(input), options);
}

//===--------------------------------------------------------------------===//
// delta_list_files
//===--------------------------------------------------------------------===//
struct TransformState {
	std::vector<std::vector<std::string>> transforms;
	std::shared_ptr<DeltaTable> table;
	Factory *factory;
	std::string error;
};

void ListTransforms(ffi::NullableCvoid context, ffi::KernelStringSlice, int64_t, int64_t, const ffi::Stats *,
                    const ffi::CDvInfo *, const ffi::Expression *transform, const ffi::CStringMap *) {
	auto &state = *static_cast<TransformState *>(context);
	try {
		std::vector<std::string> result;
		if (transform) {
			for (auto &expression : VisitKernelExpression(*state.factory, transform)) {
				for (auto &child : expression.children) {
					result.push_back(child.ToString());
				}
			}
		}
		state.transforms.push_back(std::move(result));
	} catch (std::exception &ex) {
		if (state.error.empty()) {
			state.error = ex.what();
		}
	}
}

void ListTransformMetadata(ffi::NullableCvoid context, ffi::SharedScanMetadata *metadata) {
	auto &state = *static_cast<TransformState *>(context);
	auto result = ffi::visit_scan_metadata(metadata, state.table->engine->engine, context, ListTransforms);
	if (result.tag == ffi::ExternResult<bool>::Tag::Err) {
		try {
			ThrowKernelError(result.err._0);
		} catch (std::exception &ex) {
			state.error = ex.what();
		}
	}
	ffi::free_scan_metadata(metadata);
}

std::vector<std::vector<std::string>> ListFileTransforms(Context &context, const std::shared_ptr<DeltaTable> &table) {
	TransformState state;
	state.table = table;
	state.factory = &context.GetFactory();
	auto scan = Unpack(ffi::scan(table->snapshot->snapshot, table->engine->engine, nullptr, nullptr));
	auto iterator_result = ffi::scan_metadata_iter_init(table->engine->engine, scan);
	if (iterator_result.tag == ffi::ExternResult<ffi::SharedScanMetadataIterator *>::Tag::Err) {
		ffi::free_scan(scan);
		ThrowKernelError(iterator_result.err._0);
	}
	auto iterator = iterator_result.ok._0;
	while (state.error.empty()) {
		auto result = ffi::scan_metadata_next(iterator, &state, ListTransformMetadata);
		if (result.tag == ffi::ExternResult<bool>::Tag::Err) {
			try {
				ThrowKernelError(result.err._0);
			} catch (std::exception &ex) {
				state.error = ex.what();
			}
			break;
		}
		if (!result.ok._0) {
			break;
		}
	}
	ffi::free_scan_metadata_iter(iterator);
	ffi::free_scan(scan);
	if (!state.error.empty()) {
		throw IOException(state.error);
	}
	return std::move(state.transforms);
}

void ListFilesBind(TableFunction::BindInput &input) {
	auto &context = input.GetContext();
	auto &factory = context.GetFactory();
	auto table = LoadArgumentTable(input);
	auto delete_count = NamedArgument(input, "delete_count");
	auto transform_expression = NamedArgument(input, "transform_expression");
	bool with_delete_count = delete_count && delete_count->Get<bool>();
	bool with_transform = transform_expression && transform_expression->Get<bool>();
	input.AddResultColumn("data_file", factory.ParseType("VARCHAR"));
	input.AddResultColumn("cardinality", factory.ParseType("UBIGINT"));
	input.AddResultColumn("partitions", factory.ParseType("MAP(VARCHAR, VARCHAR)"));
	input.AddResultColumn("have_deletes", factory.ParseType("BOOLEAN"));
	if (with_delete_count) {
		input.AddResultColumn("delete_count", factory.ParseType("UBIGINT"));
	}
	if (with_transform) {
		input.AddResultColumn("transform_expression", factory.ParseType("VARCHAR[]"));
	}
	auto files = ListDataFiles(context, *table);
	std::vector<std::vector<std::string>> transforms;
	if (with_transform) {
		transforms = ListFileTransforms(context, table);
	}
	auto varchar = factory.ParseType("VARCHAR");
	RowsData data;
	auto root = table->path;
	for (idx_t i = 0; i < files.size(); i++) {
		auto &file = files[i];
		std::vector<Value> row;
		auto path = file.path;
		if (path.find("://") == std::string::npos && !StartsWith(path, "/")) {
			path = root + path;
		}
		row.push_back(Value::Create(factory, varchar_t(ToDuckDBPath(path))));
		row.push_back(file.num_records ? Value::Create(factory, static_cast<uint64_t>(*file.num_records))
		                               : Value::CreateNull(factory, factory.ParseType("UBIGINT")));
		std::vector<std::pair<Value, Value>> partitions;
		for (auto &partition : file.partition_values) {
			partitions.emplace_back(Value::Create(factory, varchar_t(partition.first)),
			                        partition.second ? Value::Create(factory, varchar_t(*partition.second))
			                                         : Value::CreateNull(factory, varchar));
		}
		row.push_back(partitions.empty() ? Value::CreateMap(factory, varchar, varchar)
		                                 : Value::CreateMap(factory, partitions));
		row.push_back(Value::Create(factory, file.has_deletion_vector));
		if (with_delete_count) {
			row.push_back(Value::Create(factory, static_cast<uint64_t>(file.deleted_rows)));
		}
		if (with_transform) {
			std::vector<Value> items;
			if (i < transforms.size()) {
				for (auto &text : transforms[i]) {
					items.push_back(Value::Create(factory, varchar_t(text)));
				}
			}
			row.push_back(items.empty() ? Value::CreateList(factory, varchar) : Value::CreateList(factory, items));
		}
		data.rows.push_back(std::move(row));
	}
	input.SetBindData<RowsData>(std::move(data));
}

//===--------------------------------------------------------------------===//
// delta_domain_metadata
//===--------------------------------------------------------------------===//
void DomainMetadataBind(TableFunction::BindInput &input) {
	auto &context = input.GetContext();
	auto &factory = context.GetFactory();
	auto table = LoadArgumentTable(input);
	input.AddResultColumn("domain", factory.ParseType("VARCHAR"));
	input.AddResultColumn("configuration", factory.ParseType("VARCHAR"));
	struct VisitorData {
		Factory *factory;
		std::vector<std::vector<Value>> rows;
	} visitor {&factory, {}};
	Unpack(ffi::visit_domain_metadata(
	    table->snapshot->snapshot, table->engine->engine, &visitor,
	    [](ffi::NullableCvoid context, ffi::KernelStringSlice domain, ffi::KernelStringSlice configuration) {
		    auto &data = *static_cast<VisitorData *>(context);
		    std::vector<Value> row;
		    row.push_back(Value::Create(*data.factory, varchar_t(FromDeltaString(domain))));
		    row.push_back(Value::Create(*data.factory, varchar_t(FromDeltaString(configuration))));
		    data.rows.push_back(std::move(row));
	    }));
	RowsData data;
	data.rows = std::move(visitor.rows);
	input.SetBindData<RowsData>(std::move(data));
}

//===--------------------------------------------------------------------===//
// delta_get_transaction_version / delta_set_transaction_version
//===--------------------------------------------------------------------===//
struct TransactionVersionData {
	std::string name;
	std::string app_id;
	uint64_t new_version = 0;
	std::optional<uint64_t> expected_version;
};

struct TransactionVersionState {
	bool finished = false;
};

void TransactionVersionInit(TableFunction::InitGlobalInput &input) {
	input.SetGlobalState<TransactionVersionState>();
}

void GetTransactionVersionBind(TableFunction::BindInput &input) {
	TransactionVersionData data;
	data.name = GetText(input.GetConstantArgument(0));
	data.app_id = GetText(input.GetConstantArgument(1));
	input.AddResultColumn("version", input.GetContext().GetFactory().ParseType("UBIGINT"));
	input.SetBindData<TransactionVersionData>(std::move(data));
}

void GetTransactionVersionExec(TableFunction::ExecInput &input) {
	auto &data = input.GetBindData<TransactionVersionData>();
	auto &state = input.GetGlobalState<TransactionVersionState>();
	auto chunk = input.GetOutputChunk();
	auto vector = chunk.GetVector(0);
	if (state.finished) {
		vector.SetSize(0);
		return;
	}
	state.finished = true;
	auto &context = input.GetContext();
	auto &factory = context.GetFactory();
	auto version = GetAppVersion(context, data.name, data.app_id);
	vector.SetSize(1);
	vector.SetValue(0, version ? Value::Create(factory, *version)
	                           : Value::CreateNull(factory, factory.ParseType("UBIGINT")));
}

void SetTransactionVersionBind(TableFunction::BindInput &input) {
	TransactionVersionData data;
	data.name = GetText(input.GetConstantArgument(0));
	data.app_id = GetText(input.GetConstantArgument(1));
	auto new_version = input.GetConstantArgument(2);
	if (new_version.IsNull()) {
		throw InvalidInputException("delta_set_transaction_version: new_version cannot be NULL");
	}
	data.new_version = new_version.Get<uint64_t>();
	auto expected = input.GetConstantArgument(3);
	if (!expected.IsNull()) {
		data.expected_version = expected.Get<uint64_t>();
	}
	input.AddResultColumn("Success", input.GetContext().GetFactory().ParseType("BOOLEAN"));
	input.SetBindData<TransactionVersionData>(std::move(data));
}

void SetTransactionVersionExec(TableFunction::ExecInput &input) {
	auto &data = input.GetBindData<TransactionVersionData>();
	auto &state = input.GetGlobalState<TransactionVersionState>();
	auto chunk = input.GetOutputChunk();
	auto vector = chunk.GetVector(0);
	if (!state.finished) {
		state.finished = true;
		SetAppVersion(input.GetContext(), data.name, data.app_id, data.new_version, data.expected_version);
	}
	vector.SetSize(0);
}

//===--------------------------------------------------------------------===//
// Scalar functions
//===--------------------------------------------------------------------===//
void WriteBlobExec(ScalarFunction::ExecInput &input) {
	auto &context = input.GetContext();
	auto fs = context.GetFileSystem();
	ScalarExecutor::Execute<bool, std::string_view, std::string_view>(
	    input, [&](std::string_view path_view, std::string_view blob) {
		    std::string path(path_view);
		    auto pos = path.find_last_of('/');
		    if (pos != std::string::npos && pos > 0) {
			    auto directory = path.substr(0, pos);
			    std::string current;
			    idx_t start = 0;
			    while (start <= directory.size()) {
				    auto next = directory.find('/', start);
				    if (next == std::string::npos) {
					    next = directory.size();
				    }
				    current = directory.substr(0, next);
				    if (!current.empty() && !fs.Exists(current)) {
					    fs.CreateDirectory(current);
				    }
				    start = next + 1;
			    }
		    }
		    auto handle = fs.OpenFile(path, {FileFlags::FILE_CREATE, FileFlags::WRITE});
		    idx_t written = 0;
		    while (written < blob.size()) {
			    auto bytes = handle.Write(blob.data() + written, blob.size() - written);
			    if (bytes == 0) {
				    throw IOException("Could not write " + path);
			    }
			    written += bytes;
		    }
		    return true;
	    });
}

void TestExpressionExec(ScalarFunction::ExecInput &input) {
	auto &context = input.GetContext();
	auto &factory = context.GetFactory();
	std::vector<Value> items;
	auto expression = ffi::get_testing_kernel_expression();
	for (auto &root : VisitKernelExpression(factory, expression)) {
		for (auto &child : root.children) {
			items.push_back(Value::Create(factory, varchar_t(child.ToString())));
		}
	}
	ffi::free_kernel_expression(expression);
	auto predicate = ffi::get_testing_kernel_predicate();
	for (auto &root : VisitKernelPredicate(factory, predicate)) {
		for (auto &child : root.children) {
			items.push_back(Value::Create(factory, varchar_t(child.ToString())));
		}
	}
	ffi::free_kernel_predicate(predicate);
	auto result = input.GetResult();
	auto value =
	    items.empty() ? Value::CreateList(factory, factory.ParseType("VARCHAR")) : Value::CreateList(factory, items);
	result.MakeConstant(value, input.GetRowCount());
}

//===--------------------------------------------------------------------===//
// Macros
//===--------------------------------------------------------------------===//
constexpr const char *FILTER_PUSHDOWN_MACRO = R"(
SELECT
    l1.message as query_string,
    parse_delta_filter_logline(l2.message)['type'] as filter_type,
    parse_delta_filter_logline(l2.message)['files_before'] as files_before,
    parse_delta_filter_logline(l2.message)['files_after'] as files_after,
    parse_delta_filter_logline(l2.message)['filters_before'] as filters_before,
    parse_delta_filter_logline(l2.message)['filters_after'] as filters_after,
    parse_delta_filter_logline(l2.message)['path'] as path
FROM duckdb_logs as l1
JOIN duckdb_logs as l2 ON
    l1.transaction_id = l2.transaction_id
WHERE
    l2.type='delta.FilterPushdown' AND
    l1.type = 'QueryLog'
ORDER BY l1.transaction_id
)";

constexpr const char *FILTER_PUSHDOWN_MACRO_TPCDS = R"(
SELECT
    query_nr as tpcds_query,
    filter_type,
    files_before,
    files_after,
    filters_before,
    filters_after,
    path
FROM
    delta_filter_pushdown_log()
JOIN
    tpcds_queries() as tpcds_queries on tpcds_queries."query"=query_string
)";

constexpr const char *COPY_DIR_MACRO = R"(
    select write_blob("dst_dir" || filename[length("src_dir")+1:], content) from read_blob( "src_dir" || '/**')
)";

void RegisterMacro(Extension &extension, Factory &factory, bool table, const std::string &name, const std::string &body,
                   const std::vector<std::string> &parameters) {
	auto macro = table ? MacroFunction::CreateTable(factory) : MacroFunction::CreateScalar(factory);
	macro.SetName(name);
	macro.SetBody(body);
	macro.WithSignature([&](FunctionSignature &signature) {
		for (auto &parameter : parameters) {
			signature.AddParameter(parameter, factory.CreateType(LogicalTypeId::ANY));
		}
	});
	extension.Register(macro);
}

} // namespace

void RegisterFunctions(Extension &extension, Factory &factory) {
	auto list_files = TableFunction::Create(factory);
	list_files.SetName("delta_list_files");
	list_files.WithSignature([&](FunctionSignature &signature) {
		signature.AddParameter(factory.ParseType("VARCHAR"));
		signature.AddTypedKwarg("options", "transform_expression", factory.ParseType("BOOLEAN"));
		signature.AddTypedKwarg("options", "delete_count", factory.ParseType("BOOLEAN"));
		signature.AddTypedKwarg("options", "version", factory.ParseType("UBIGINT"));
	});
	list_files.SetBindCallback(ListFilesBind);
	list_files.SetInitGlobalCallback(RowsInit);
	list_files.SetExecCallback(RowsExec);
	extension.Register(list_files);

	auto domain_metadata = TableFunction::Create(factory);
	domain_metadata.SetName("delta_domain_metadata");
	domain_metadata.WithSignature([&](FunctionSignature &signature) {
		signature.AddParameter(factory.ParseType("VARCHAR"));
		signature.AddTypedKwarg("options", "version", factory.ParseType("UBIGINT"));
	});
	domain_metadata.SetBindCallback(DomainMetadataBind);
	domain_metadata.SetInitGlobalCallback(RowsInit);
	domain_metadata.SetExecCallback(RowsExec);
	extension.Register(domain_metadata);

	auto get_version = TableFunction::Create(factory);
	get_version.SetName("delta_get_transaction_version");
	get_version.WithSignature([&](FunctionSignature &signature) {
		signature.AddParameter(factory.ParseType("VARCHAR"));
		signature.AddParameter(factory.ParseType("VARCHAR"));
	});
	get_version.SetBindCallback(GetTransactionVersionBind);
	get_version.SetInitGlobalCallback(TransactionVersionInit);
	get_version.SetExecCallback(GetTransactionVersionExec);
	extension.Register(get_version);

	auto set_version = TableFunction::Create(factory);
	set_version.SetName("delta_set_transaction_version");
	set_version.WithSignature([&](FunctionSignature &signature) {
		signature.AddParameter(factory.ParseType("VARCHAR"));
		signature.AddParameter(factory.ParseType("VARCHAR"));
		signature.AddParameter(factory.ParseType("UBIGINT"));
		signature.AddParameter(factory.ParseType("UBIGINT"));
	});
	set_version.SetBindCallback(SetTransactionVersionBind);
	set_version.SetInitGlobalCallback(TransactionVersionInit);
	set_version.SetExecCallback(SetTransactionVersionExec);
	extension.Register(set_version);

	auto write_blob = ScalarFunction::Create(factory);
	write_blob.SetName("write_blob");
	write_blob.WithSignature([&](FunctionSignature &signature) {
		signature.AddParameter(factory.ParseType("VARCHAR"));
		signature.AddParameter(factory.ParseType("BLOB"));
		signature.SetReturnType(factory.ParseType("BOOLEAN"));
	});
	write_blob.SetExecCallback(WriteBlobExec);
	extension.Register(write_blob);

	auto test_expression = ScalarFunction::Create(factory);
	test_expression.SetName("get_delta_test_expression");
	test_expression.WithSignature(
	    [&](FunctionSignature &signature) { signature.SetReturnType(factory.ParseType("VARCHAR[]")); });
	test_expression.SetExecCallback(TestExpressionExec);
	extension.Register(test_expression);

	RegisterMacro(extension, factory, false, "parse_delta_filter_logline",
	              "x::STRUCT(path VARCHAR, type VARCHAR, filters_before VARCHAR[], filters_after VARCHAR[], "
	              "files_before BIGINT, files_after BIGINT)",
	              {"x"});
	RegisterMacro(extension, factory, true, "delta_filter_pushdown_log", FILTER_PUSHDOWN_MACRO, {});
	RegisterMacro(extension, factory, true, "delta_filter_pushdown_log_tpcds", FILTER_PUSHDOWN_MACRO_TPCDS, {});
	RegisterMacro(extension, factory, true, "copy_dir", COPY_DIR_MACRO, {"src_dir", "dst_dir"});
}

//===--------------------------------------------------------------------===//
// Interval kinds
//===--------------------------------------------------------------------===//
namespace {

constexpr const char *YEAR_MONTH_NAME = "INTERVAL_YEAR_MONTH";
constexpr const char *DAY_TIME_NAME = "INTERVAL_DAY_TIME";
constexpr int64_t MICROS_PER_DAY = 86400000000LL;

std::string IntervalText(const interval_t &value) {
	std::string result;
	auto years = value.months / 12;
	auto months = value.months % 12;
	auto append = [&](int64_t count, const char *unit) {
		if (count == 0) {
			return;
		}
		result +=
		    (result.empty() ? "" : " ") + std::to_string(count) + " " + unit + (count == 1 || count == -1 ? "" : "s");
	};
	append(years, "year");
	append(months, "month");
	append(value.days, "day");
	if (value.micros != 0) {
		auto micros = value.micros;
		std::string sign = micros < 0 ? "-" : "";
		auto magnitude = micros < 0 ? -static_cast<uint64_t>(micros) : static_cast<uint64_t>(micros);
		char buffer[64];
		auto hours = magnitude / 3600000000ULL;
		auto minutes = (magnitude / 60000000ULL) % 60;
		auto seconds = (magnitude / 1000000ULL) % 60;
		auto fraction = magnitude % 1000000ULL;
		if (fraction) {
			snprintf(buffer, sizeof(buffer), "%s%02llu:%02llu:%02llu.%06llu", sign.c_str(),
			         static_cast<unsigned long long>(hours), static_cast<unsigned long long>(minutes),
			         static_cast<unsigned long long>(seconds), static_cast<unsigned long long>(fraction));
		} else {
			snprintf(buffer, sizeof(buffer), "%s%02llu:%02llu:%02llu", sign.c_str(),
			         static_cast<unsigned long long>(hours), static_cast<unsigned long long>(minutes),
			         static_cast<unsigned long long>(seconds));
		}
		result += (result.empty() ? "" : " ") + std::string(buffer);
	}
	return result.empty() ? "00:00:00" : result;
}

void MonthsToYearMonth(ScalarFunction::ExecInput &input) {
	ScalarExecutor::Execute<interval_t, int32_t>(input, [](int32_t months) {
		interval_t value;
		value.months = months;
		value.days = 0;
		value.micros = 0;
		return value;
	});
}

void MicrosToDayTime(ScalarFunction::ExecInput &input) {
	ScalarExecutor::Execute<interval_t, int64_t>(input, [](int64_t micros) {
		interval_t value;
		value.months = 0;
		value.days = 0;
		value.micros = micros;
		return value;
	});
}

bool ToYearMonth(interval_t value, interval_t &result, std::string &error) {
	if (value.days != 0 || value.micros != 0) {
		error = "Cannot cast INTERVAL '" + IntervalText(value) + "' to " + YEAR_MONTH_NAME +
		        ": a Delta year-month interval holds whole months only";
		return false;
	}
	result = value;
	return true;
}

bool ToDayTime(interval_t value, interval_t &result, std::string &error) {
	__int128 total = static_cast<__int128>(value.days) * MICROS_PER_DAY + value.micros;
	if (value.months != 0 || total > std::numeric_limits<int64_t>::max() ||
	    total < std::numeric_limits<int64_t>::min()) {
		error = "Cannot cast INTERVAL '" + IntervalText(value) + "' to " + DAY_TIME_NAME + ": " +
		        (value.months != 0 ? "a Delta day-time interval holds no months"
		                           : "it is out of range for a Delta day-time interval");
		return false;
	}
	result.months = 0;
	result.days = 0;
	result.micros = static_cast<int64_t>(total);
	return true;
}

template <bool (*CONVERT)(interval_t, interval_t &, std::string &)>
void IntervalCast(ScalarFunction::ExecInput &input) {
	ScalarExecutor::Execute<interval_t, interval_t>(input, [](interval_t value) {
		interval_t result;
		std::string error;
		if (!CONVERT(value, result, error)) {
			throw ConversionException(error);
		}
		return result;
	});
}

//! TRY_CAST: writes NULL for each row that does not convert, then reports the failure once the batch is written
template <bool (*CONVERT)(interval_t, interval_t &, std::string &)>
void IntervalTryCast(ScalarFunction::ExecInput &input) {
	auto count = input.GetRowCount();
	auto source = input.GetArg(0);
	auto result = input.GetResult();
	VectorReader<interval_t> reader(source);
	VectorWriter<interval_t> writer(result, count);
	std::string first_error;
	for (idx_t i = 0; i < count; i++) {
		interval_t converted;
		std::string error;
		if (!reader.IsValid(i)) {
			writer.SetNull(i);
		} else if (CONVERT(reader.Get(i), converted, error)) {
			writer.Set(i, converted);
		} else {
			writer.SetNull(i);
			if (first_error.empty()) {
				first_error = error;
			}
		}
	}
	if (!first_error.empty()) {
		throw ConversionException(first_error);
	}
}

void KindToInterval(ScalarFunction::ExecInput &input) {
	ScalarExecutor::Execute<interval_t, interval_t>(input, [](interval_t value) { return value; });
}

void RegisterCast(Extension &extension, Factory &factory, const LogicalType &source, const LogicalType &target,
                  ScalarFunction::ExecCallback exec, int64_t implicit_cost = -1,
                  ScalarFunction::ExecCallback try_exec = nullptr) {
	auto make = [&](ScalarFunction::ExecCallback exec) {
		auto function = ScalarFunction::Create(factory);
		function.SetName("__delta_interval_cast");
		function.WithSignature([&](FunctionSignature &signature) {
			signature.AddParameter(source.Copy());
			signature.SetReturnType(target.Copy());
		});
		function.SetExecCallback(exec);
		return function;
	};
	auto cast = CastFunction::Create(factory);
	cast.SetSourceType(source.Copy()).SetTargetType(target.Copy());
	auto function = make(exec);
	cast.SetFunction(function);
	auto try_function = make(try_exec ? try_exec : exec);
	cast.SetTryFunction(try_function);
	if (implicit_cost >= 0) {
		cast.SetImplicitCastCost(implicit_cost);
	}
	extension.Register(cast);
}

//! A kind is not a count, whatever its storage: `ym::INTEGER` is refused while the cast is bound
struct NumberCastRefusal {
	std::string message;
};

void RefuseNumberCast(ScalarFunction::BindInput &input) {
	throw ConversionException(input.GetUserData<NumberCastRefusal>().message);
}

void UnreachableNumberCast(ScalarFunction::ExecInput &) {
	throw InternalException("A cast of a Delta interval to a number should have been refused at bind");
}

void RegisterNumberCastRefusals(Extension &extension, Factory &factory, const LogicalType &kind, const char *name) {
	for (auto number : {"TINYINT", "SMALLINT", "INTEGER", "BIGINT", "HUGEINT", "UTINYINT", "USMALLINT", "UINTEGER",
	                    "UBIGINT", "UHUGEINT", "FLOAT", "DOUBLE"}) {
		auto target = factory.ParseType(number);
		auto function = ScalarFunction::Create(factory);
		function.SetName("__delta_interval_cast");
		function.WithSignature([&](FunctionSignature &signature) {
			signature.AddParameter(kind.Copy());
			signature.SetReturnType(target.Copy());
		});
		function.SetBindCallback(RefuseNumberCast);
		function.SetExecCallback(UnreachableNumberCast);
		function.SetUserData<NumberCastRefusal>(NumberCastRefusal {std::string("Cannot cast ") + name + " to " +
		                                                           number + ": a Delta interval is not a number"});
		auto cast = CastFunction::Create(factory);
		cast.SetSourceType(kind.Copy()).SetTargetType(target.Copy());
		cast.SetFunction(function);
		cast.SetTryFunction(function);
		extension.Register(cast);
	}
}

//! The name `+`, `-`, `add` or `subtract` is registered under, as the refusal names it
struct ArithmeticName {
	std::string name;
};

//! Without these overloads `ym + dt` binds to INTERVAL + INTERVAL through the implicit casts and mixes the kinds
//! (`'1 month' - '30 days'` = 0). The exact pair wins over the casts and is refused while the call is bound; an
//! untyped NULL operand folds the call to NULL before that, as for any function.
void RefuseMixedArithmetic(ScalarFunction::ResolveTypesInput &input) {
	throw BinderException("Cannot apply \"" + input.GetUserData<ArithmeticName>().name + "\" to " +
	                      input.GetArgType(0).ToText() + " and " + input.GetArgType(1).ToText() +
	                      ": Delta keeps year-month and day-time intervals apart. Cast to INTERVAL first to use "
	                      "DuckDB's INTERVAL semantics");
}

void UnreachableMixedArithmetic(ScalarFunction::ExecInput &) {
	throw InternalException("Delta interval arithmetic across kinds should have been refused at bind");
}

interval_t AddIntervals(interval_t left, interval_t right, bool subtract) {
	interval_t result;
	bool overflow;
	if (subtract) {
		overflow = __builtin_sub_overflow(left.months, right.months, &result.months) ||
		           __builtin_sub_overflow(left.days, right.days, &result.days) ||
		           __builtin_sub_overflow(left.micros, right.micros, &result.micros);
	} else {
		overflow = __builtin_add_overflow(left.months, right.months, &result.months) ||
		           __builtin_add_overflow(left.days, right.days, &result.days) ||
		           __builtin_add_overflow(left.micros, right.micros, &result.micros);
	}
	if (overflow) {
		throw OutOfRangeException(std::string("Overflow in ") + (subtract ? "subtraction" : "addition") +
		                          " of INTERVAL");
	}
	return result;
}

//! A string next to a kind (`ym - '1 month'`) takes the kind and must fit it, as in a comparison. Without this
//! overload the string would bind to the refused pair, whose other kind it would then have to fit.
template <bool SUBTRACT, idx_t TEXT, bool (*CONVERT)(interval_t, interval_t &, std::string &)>
void TextArithmetic(ScalarFunction::ExecInput &input) {
	auto &factory = input.GetContext().GetFactory();
	auto count = input.GetRowCount();
	std::vector<LogicalType> types;
	types.push_back(factory.ParseType("INTERVAL"));
	DataChunk parsed(factory, types);
	auto text = parsed.GetVector(0);
	input.GetArg(TEXT).Cast(factory, text);
	auto kind = input.GetArg(1 - TEXT);
	auto result = input.GetResult();
	auto fit = [](interval_t value) {
		interval_t converted;
		std::string error;
		if (!CONVERT(value, converted, error)) {
			throw ConversionException(error);
		}
		return converted;
	};
	auto &left = TEXT == 0 ? text : kind;
	auto &right = TEXT == 0 ? kind : text;
	ScalarExecutor::Execute<interval_t, interval_t, interval_t>(
	    left, right, result, count, [&](interval_t left_value, interval_t right_value) {
		    if (TEXT == 0) {
			    left_value = fit(left_value);
		    } else {
			    right_value = fit(right_value);
		    }
		    return AddIntervals(left_value, right_value, SUBTRACT);
	    });
}

template <bool SUBTRACT>
void RegisterArithmetic(Extension &extension, Factory &factory, const std::string &name, const LogicalType &year_month,
                        const LogicalType &day_time) {
	auto varchar = factory.ParseType("VARCHAR");
	auto add = [&](const LogicalType &left, const LogicalType &right, const LogicalType &result,
	               ScalarFunction::ExecCallback exec) {
		auto function = ScalarFunction::Create(factory);
		function.SetName(name);
		function.WithSignature([&](FunctionSignature &signature) {
			signature.AddParameter(left.Copy());
			signature.AddParameter(right.Copy());
			signature.SetReturnType(result.Copy());
		});
		function.SetExecCallback(exec);
		return function;
	};
	for (auto kinds : {std::make_pair(&year_month, &day_time), std::make_pair(&day_time, &year_month)}) {
		auto refused = add(*kinds.first, *kinds.second, factory.CreateType(LogicalTypeId::ANY), UnreachableMixedArithmetic);
		refused.SetResolveTypesCallback(RefuseMixedArithmetic);
		refused.template SetUserData<ArithmeticName>(ArithmeticName {name});
		extension.Register(refused);
	}
	auto ym_left = add(year_month, varchar, year_month, TextArithmetic<SUBTRACT, 1, ToYearMonth>);
	extension.Register(ym_left);
	auto ym_right = add(varchar, year_month, year_month, TextArithmetic<SUBTRACT, 0, ToYearMonth>);
	extension.Register(ym_right);
	auto dt_left = add(day_time, varchar, day_time, TextArithmetic<SUBTRACT, 1, ToDayTime>);
	extension.Register(dt_left);
	auto dt_right = add(varchar, day_time, day_time, TextArithmetic<SUBTRACT, 0, ToDayTime>);
	extension.Register(dt_right);
}

} // namespace

bool IsDeltaIntervalType(const std::string &type) {
	return type == YEAR_MONTH_NAME || type == DAY_TIME_NAME;
}

void RegisterIntervalTypes(Extension &extension, Factory &factory) {
	auto interval = factory.ParseType("INTERVAL");
	for (auto name : {YEAR_MONTH_NAME, DAY_TIME_NAME}) {
		auto type = CustomType::Create(factory);
		type.SetName(name);
		type.SetBaseType(interval.Copy());
		extension.Register(type);
	}
	auto year_month = interval.WithAlias(factory, YEAR_MONTH_NAME);
	auto day_time = interval.WithAlias(factory, DAY_TIME_NAME);
	RegisterCast(extension, factory, factory.ParseType("INTEGER"), year_month, MonthsToYearMonth);
	RegisterCast(extension, factory, factory.ParseType("BIGINT"), day_time, MicrosToDayTime);
	RegisterCast(extension, factory, interval, year_month, IntervalCast<ToYearMonth>, -1, IntervalTryCast<ToYearMonth>);
	RegisterCast(extension, factory, interval, day_time, IntervalCast<ToDayTime>, -1, IntervalTryCast<ToDayTime>);
	RegisterCast(extension, factory, year_month, interval, KindToInterval, 1);
	RegisterCast(extension, factory, day_time, interval, KindToInterval, 1);
	RegisterNumberCastRefusals(extension, factory, year_month, YEAR_MONTH_NAME);
	RegisterNumberCastRefusals(extension, factory, day_time, DAY_TIME_NAME);
	// `add` and `subtract` are separate catalog entries from `+` and `-`, so each gets the overloads
	for (auto name : {"+", "add"}) {
		RegisterArithmetic<false>(extension, factory, name, year_month, day_time);
	}
	for (auto name : {"-", "subtract"}) {
		RegisterArithmetic<true>(extension, factory, name, year_month, day_time);
	}
}

} // namespace delta_v2
