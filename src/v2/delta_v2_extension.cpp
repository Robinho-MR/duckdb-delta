#include "delta_v2.hpp"

namespace delta_v2 {

namespace {

void LoadRequiredExtension(Context &context, const std::string &name) {
	try {
		context.AutoloadExtension(name);
	} catch (std::exception &ex) {
		throw MissingExtensionException("The delta extension requires the " + name +
		                                " extension, but it could not be loaded. Try running \"INSTALL " + name +
		                                "; LOAD " + name + ";\" first.\nCause: " + ex.what());
	}
}

void RegisterOption(Extension &extension, Factory &factory, const std::string &name, const std::string &type,
                    const Value &default_value, const std::string &description,
                    CustomOption::UpdateCallback update = nullptr) {
	auto option = CustomOption::Create(factory);
	option.SetName(name).SetType(factory.ParseType(type)).SetDefaultValue(default_value).SetDescription(description);
	if (update) {
		option.SetUpdateCallback(update);
	}
	extension.Register(option);
}

//! The connection kernel events are logged through while delta_kernel_logging is on
struct KernelLogger {
	std::mutex lock;
	std::optional<Connection> connection;
};

KernelLogger &GetKernelLogger() {
	// leaked: kernel threads may still log while the process exits
	static auto logger = new KernelLogger();
	return *logger;
}

void KernelEvent(ffi::Event event) {
	auto &logger = GetKernelLogger();
	std::lock_guard<std::mutex> guard(logger.lock);
	if (!logger.connection) {
		return;
	}
	auto level = LogLevel::LOG_INFO;
	switch (event.level) {
	case ffi::Level::ERROR:
		level = LogLevel::LOG_ERROR;
		break;
	case ffi::Level::WARN:
		level = LogLevel::LOG_WARNING;
		break;
	case ffi::Level::INFO:
		level = LogLevel::LOG_INFO;
		break;
	case ffi::Level::DEBUG:
		level = LogLevel::LOG_DEBUG;
		break;
	case ffi::Level::TRACE:
		level = LogLevel::LOG_TRACE;
		break;
	}
	auto file = FromDeltaString(event.file);
	std::string message = "{'target': " + SQLString(FromDeltaString(event.target)) +
	                      ", 'message': " + SQLString(FromDeltaString(event.message)) +
	                      ", 'file': " + (file.empty() ? std::string("NULL") : SQLString(file)) +
	                      ", 'line': " + (file.empty() ? std::string("NULL") : std::to_string(event.line)) + "}";
	try {
		logger.connection->Log(level, message, "DeltaKernel");
	} catch (std::exception &) {
	}
}

void KernelLoggingUpdate(CustomOption::UpdateInput &input) {
	auto value = input.GetValue();
	auto enabled = !value.IsNull() && value.Get<bool>();
	auto &logger = GetKernelLogger();
	std::lock_guard<std::mutex> guard(logger.lock);
	if (enabled) {
		if (!logger.connection) {
			logger.connection.emplace(input.GetContext().Connect());
		}
		ffi::enable_event_tracing(KernelEvent, ffi::Level::TRACE);
	} else {
		logger.connection.reset();
	}
}

void RegisterLogType(Extension &extension, Factory &factory, const std::string &name, LogLevel level) {
	auto log_type = LogType::Create(factory);
	log_type.SetName(name).SetLevel(level);
	extension.Register(log_type);
}

} // namespace

} // namespace delta_v2

using namespace duckdb::cxx;

DUCKDB_CPP_EXTENSION_ENTRYPOINT(Extension &extension, Context &context) {
	// the scans read the data files through read_parquet, and the writes go through COPY ... (FORMAT parquet)
	delta_v2::LoadRequiredExtension(context, "parquet");
	auto &factory = context.GetFactory();
	delta_v2::RegisterOption(extension, factory, "delta_scan_explain_files_filtered", "BOOLEAN",
	                         Value::Create(factory, true),
	                         "Adds the filtered files to the explain output. Warning: this may impact performance of "
	                         "delta scan during explain analyze queries.");
	delta_v2::RegisterOption(extension, factory, delta_v2::COLUMN_MAPPING_POLICY_SETTING, "VARCHAR",
	                         Value::Create(factory, varchar_t("strict")),
	                         "How to read a data file of a column-mapped table that does not conform to the Delta "
	                         "protocol, such as an id-mode file without parquet field ids. 'strict' refuses the "
	                         "file; 'lenient' matches its columns by name and logs a warning.");
	delta_v2::RegisterOption(
	    extension, factory, "delta_kernel_logging", "BOOLEAN", Value::Create(factory, false),
	    "Forwards the internal logging of the Delta Kernel to the duckdb logger. Warning: this may "
	    "impact performance even with DuckDB logging disabled.",
	    delta_v2::KernelLoggingUpdate);
	for (auto name : {"delta", "DeltaKernel", "delta.FilterPushdown", "delta.TimeTravel", "delta.Commit",
	                  "delta.DeltaMultiFileList", "delta.ColumnMapping", "delta.CreateTable"}) {
		delta_v2::RegisterLogType(extension, factory, name, LogLevel::LOG_DEBUG);
	}
	delta_v2::RegisterIntervalTypes(extension, factory);
	delta_v2::RegisterScanFunctions(extension, factory);
	delta_v2::RegisterFunctions(extension, factory);
	delta_v2::RegisterCatalog(extension, factory);
}
