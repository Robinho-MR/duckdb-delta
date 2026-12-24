#include "delta_v2.hpp"

#include <algorithm>
#include <cstring>
#include <functional>
#include <limits>
#include <set>
#include <unistd.h>

namespace delta_v2 {

//===--------------------------------------------------------------------===//
// Strings and errors
//===--------------------------------------------------------------------===//
namespace {

struct DeltaEngineError : public ffi::EngineError {
	std::string message;
};

const char *KernelErrorName(ffi::FFIKernelError error) {
	static constexpr const char *NAMES[] = {"UnknownError",
	                                        "FFIError",
	                                        "ArrowError",
	                                        "EngineDataTypeError",
	                                        "ExtractError",
	                                        "GenericError",
	                                        "IOErrorError",
	                                        "ParquetError",
	                                        "ObjectStoreError",
	                                        "ObjectStorePathError",
	                                        "ReqwestError",
	                                        "FileNotFoundError",
	                                        "MissingColumnError",
	                                        "UnexpectedColumnTypeError",
	                                        "MissingDataError",
	                                        "MissingVersionError",
	                                        "DeletionVectorError",
	                                        "InvalidUrlError",
	                                        "MalformedJsonError",
	                                        "MissingMetadataError",
	                                        "MissingProtocolError",
	                                        "InvalidProtocolError",
	                                        "MissingMetadataAndProtocolError",
	                                        "ParseError",
	                                        "JoinFailureError",
	                                        "Utf8Error",
	                                        "ParseIntError",
	                                        "InvalidColumnMappingModeError",
	                                        "InvalidTableLocationError",
	                                        "InvalidDecimalError",
	                                        "InvalidStructDataError",
	                                        "InternalError",
	                                        "InvalidExpression",
	                                        "InvalidLogPath",
	                                        "FileAlreadyExists",
	                                        "UnsupportedError",
	                                        "ParseIntervalError",
	                                        "ChangeDataFeedUnsupported",
	                                        "ChangeDataFeedIncompatibleSchema",
	                                        "InvalidCheckpoint",
	                                        "UnusedError",
	                                        "CheckpointWriteError",
	                                        "SchemaError",
	                                        "LogHistoryError",
	                                        "RowTrackingChangeFeedUnsupported",
	                                        "CancelledError",
	                                        "InvalidTransactionStateError",
	                                        "InvalidLogSegment",
	                                        "UnpublishedVersionError",
	                                        "EmptyLogError",
	                                        "InvalidSnapshotHint",
	                                        "StartVersionNotFound",
	                                        "InvalidGeoParamsError",
	                                        "MaxCatalogVersionError",
	                                        "TableAlreadyExistsAtPath"};
	static_assert(sizeof(NAMES) / sizeof(NAMES[0]) - 1 ==
	                  static_cast<size_t>(ffi::FFIKernelError::TableAlreadyExistsAtPath),
	              "kernel error names mismatched with kernel");
	auto index = static_cast<size_t>(error);
	return index < sizeof(NAMES) / sizeof(NAMES[0]) ? NAMES[index] : "EnumOutOfRange";
}

} // namespace

ffi::KernelStringSlice ToDeltaString(const std::string &text) {
	return {text.data(), text.size()};
}

std::string FromDeltaString(ffi::KernelStringSlice slice) {
	return std::string(slice.ptr, slice.len);
}

ffi::EngineError *AllocateError(ffi::FFIKernelError etype, ffi::KernelStringSlice msg) {
	auto error = new DeltaEngineError();
	error->etype = etype;
	error->message = FromDeltaString(msg);
	return error;
}

ffi::NullableCvoid AllocateString(ffi::KernelStringSlice slice) {
	return new std::string(FromDeltaString(slice));
}

void ThrowKernelError(ffi::EngineError *error, const std::string &context) {
	if (!error) {
		throw IOException("Unknown Delta kernel error");
	}
	auto delta_error = static_cast<DeltaEngineError *>(error);
	auto etype = delta_error->etype;
	auto message = std::move(delta_error->message);
	delete delta_error;
	auto text = std::string("DeltaKernel ") + KernelErrorName(etype) + " (" +
	            std::to_string(static_cast<uint32_t>(etype)) + "): " + message;
	if (!context.empty()) {
		text = context + ": " + text;
	}
	throw IOException(text);
}

bool IsMissingMaxCatalogVersion(const std::string &message) {
	return message.find("Max catalog version is required when loading a catalog-managed table") != std::string::npos;
}

//===--------------------------------------------------------------------===//
// Paths
//===--------------------------------------------------------------------===//
std::string ToDuckDBPath(const std::string &path) {
	if (StartsWith(path, "file://localhost/")) {
		return path.substr(16);
	}
	if (StartsWith(path, "file://")) {
		return path.substr(7);
	}
	if (StartsWith(path, "file:/")) {
		return path.substr(5);
	}
	return path;
}

std::string ToDeltaPath(Context &context, const std::string &raw_path) {
	(void)context;
	std::string path = raw_path;
	if (StartsWith(raw_path, "./")) {
		char buffer[4096];
		if (getcwd(buffer, sizeof(buffer))) {
			path = "file://" + std::string(buffer) + "/" + raw_path.substr(2);
		}
	}
	if (path.empty() || path.back() != '/') {
		path += '/';
	}
	return path;
}

void CheckFileAccess(Context &context, const std::string &path) {
	auto external = GetSetting(context, "enable_external_access");
	if (external && !external->IsNull() && !external->Get<bool>()) {
		// the file system of the context checks the configuration, and throws for a path it disallows
		(void)context.GetFileSystem().Exists(ToDuckDBPath(path));
	}
}

//===--------------------------------------------------------------------===//
// Engine: the credentials of the secret that applies to the path
//===--------------------------------------------------------------------===//
namespace {

std::string ParseFromConnectionString(const std::string &connection_string, const std::string &key) {
	std::string search = key + "=";
	auto pos = connection_string.find(search);
	if (pos == std::string::npos) {
		return std::string();
	}
	auto end = connection_string.find(';', pos);
	if (end == std::string::npos) {
		end = connection_string.size();
	}
	return connection_string.substr(pos + search.size(), end - pos - search.size());
}

std::string ParseAccountNameFromEndpoint(const std::string &endpoint) {
	if (!StartsWith(endpoint, "https://")) {
		return std::string();
	}
	auto result = endpoint.find('.', 8);
	if (result == std::string::npos) {
		return std::string();
	}
	return endpoint.substr(8, result - 8);
}

struct SecretReader {
	const Secret *secret;
	bool TryGet(const std::string &key, std::string &out) const {
		if (!secret) {
			return false;
		}
		auto value = secret->GetValue(key);
		if (!value || value->IsNull()) {
			return false;
		}
		out = value->ToText();
		return true;
	}
	bool TryGet(const std::string &key, bool &out) const {
		if (!secret) {
			return false;
		}
		auto value = secret->GetValue(key);
		if (!value || value->IsNull()) {
			return false;
		}
		auto text = Lower(value->ToText());
		out = text == "true" || text == "1";
		return true;
	}
};

ffi::ExclusiveEngineBuilder *SetOption(ffi::ExclusiveEngineBuilder *builder, const std::string &key,
                                       const std::string &value) {
	return Unpack(ffi::builder_with_option(builder, ToDeltaString(key), ToDeltaString(value)));
}

ffi::ExclusiveEngineBuilder *CreateBuilder(Context &context, const std::string &path) {
	static constexpr const char *REMOTE_PREFIXES[] = {"s3://",    "gcs://", "gs://",   "r2://",
	                                                  "azure://", "az://",  "abfs://", "abfss://"};
	bool remote = false;
	for (auto prefix : REMOTE_PREFIXES) {
		remote = remote || StartsWith(path, prefix);
	}
	if (!remote) {
		auto builder = Unpack(ffi::get_engine_builder(ToDeltaString(path), AllocateError));
		return ffi::builder_with_multithreaded_executor(builder, 0, 0);
	}
	std::string bucket;
	std::string secret_type;
	auto split = [&](size_t prefix_length, const char *type, const char *what) {
		auto end = path.find('/', prefix_length);
		if (end == std::string::npos) {
			throw IOException(std::string("Invalid ") + what + " url passed to delta scan: " + path);
		}
		bucket = path.substr(prefix_length, end - prefix_length);
		secret_type = type;
	};
	if (StartsWith(path, "s3://")) {
		split(5, "s3", "s3");
	} else if (StartsWith(path, "gcs://")) {
		split(6, "gcs", "gcs");
	} else if (StartsWith(path, "gs://")) {
		split(5, "gcs", "gcs");
	} else if (StartsWith(path, "r2://")) {
		split(5, "r2", "gcs");
	} else if (StartsWith(path, "azure://") || StartsWith(path, "abfss://")) {
		split(8, "azure", "azure");
	} else if (StartsWith(path, "az://")) {
		split(5, "azure", "azure");
	} else {
		split(7, "azure", "azure");
		bucket = path.substr(8, path.find('/', 7) - 8);
	}

	auto secret = context.LookupSecret(path, secret_type);
	SecretReader reader {secret ? &*secret : nullptr};
	std::string bearer_token;
	if (secret_type == "gcs") {
		reader.TryGet("bearer_token", bearer_token);
	}
	auto gcs_bearer = !bearer_token.empty();
	std::string cleaned_path = path;
	if (StartsWith(path, "r2://")) {
		cleaned_path = "s3://" + path.substr(5);
	} else if (StartsWith(path, "gs://")) {
		cleaned_path = gcs_bearer ? path : "s3://" + path.substr(5);
	} else if (StartsWith(path, "gcs://")) {
		cleaned_path = (gcs_bearer ? std::string("gs://") : std::string("s3://")) + path.substr(6);
	}
	auto builder = Unpack(ffi::get_engine_builder(ToDeltaString(cleaned_path), AllocateError));
	if (!secret) {
		if (StartsWith(path, "r2://") || StartsWith(path, "gs://") || StartsWith(path, "gcs://")) {
			ffi::free_engine_builder(builder);
			throw NotImplementedException(
			    "Can not scan a gcs:// gs:// or r2:// url without a secret providing its endpoint currently. Please "
			    "create an R2 or GCS secret containing the credentials for this endpoint and try again.");
		}
		return ffi::builder_with_multithreaded_executor(builder, 0, 0);
	}
	if (gcs_bearer) {
		builder = SetOption(builder, "bearer_token", bearer_token);
		std::string endpoint;
		bool use_ssl = true;
		reader.TryGet("endpoint", endpoint);
		reader.TryGet("use_ssl", use_ssl);
		if (!endpoint.empty()) {
			if (!StartsWith(endpoint, "https://") && !StartsWith(endpoint, "http://")) {
				endpoint = (use_ssl ? "https://" : "http://") + endpoint;
			}
			if (StartsWith(endpoint, "http://")) {
				builder = SetOption(builder, "allow_http", "true");
			}
			builder = SetOption(builder, "google_base_url", endpoint);
		}
	} else if (secret_type == "s3" || secret_type == "gcs" || secret_type == "r2") {
		std::string key_id, secret_key, session_token, region, endpoint, url_style;
		bool use_ssl = true;
		reader.TryGet("key_id", key_id);
		reader.TryGet("secret", secret_key);
		reader.TryGet("session_token", session_token);
		reader.TryGet("region", region);
		reader.TryGet("endpoint", endpoint);
		reader.TryGet("url_style", url_style);
		reader.TryGet("use_ssl", use_ssl);
		if (key_id.empty() && secret_key.empty()) {
			builder = SetOption(builder, "skip_signature", "true");
		}
		if (!key_id.empty()) {
			builder = SetOption(builder, "aws_access_key_id", key_id);
		}
		if (!secret_key.empty()) {
			builder = SetOption(builder, "aws_secret_access_key", secret_key);
		}
		if (!session_token.empty()) {
			builder = SetOption(builder, "aws_session_token", session_token);
		}
		if (!endpoint.empty() && endpoint != "s3.amazonaws.com") {
			if (!StartsWith(endpoint, "https://") && !StartsWith(endpoint, "http://")) {
				endpoint = (use_ssl ? "https://" : "http://") + endpoint;
			}
			if (StartsWith(endpoint, "http://")) {
				builder = SetOption(builder, "allow_http", "true");
			}
			builder = SetOption(builder, "aws_endpoint", endpoint);
		} else if (StartsWith(path, "gs://") || StartsWith(path, "gcs://")) {
			builder = SetOption(builder, "aws_endpoint", "https://storage.googleapis.com");
		}
		if (secret_type == "s3" && url_style == "vhost") {
			builder = SetOption(builder, "aws_virtual_hosted_style_request", "true");
		}
		builder = SetOption(builder, "aws_region", region);
	} else if (secret_type == "azure") {
		std::string connection_string, account_name, endpoint, client_id, client_secret, tenant_id, chain;
		reader.TryGet("connection_string", connection_string);
		reader.TryGet("account_name", account_name);
		reader.TryGet("endpoint", endpoint);
		reader.TryGet("client_id", client_id);
		reader.TryGet("client_secret", client_secret);
		reader.TryGet("tenant_id", tenant_id);
		reader.TryGet("chain", chain);
		if (account_name == "onelake") {
			builder = SetOption(builder, "use_fabric_endpoint", "true");
		}
		auto provider = secret->GetProvider();
		if (provider == "access_token") {
			std::string access_token;
			reader.TryGet("access_token", access_token);
			if (access_token.empty()) {
				ffi::free_engine_builder(builder);
				throw InvalidInputException("No access_token value not found in secret provider!");
			}
			builder = SetOption(builder, "bearer_token", access_token);
		} else if (provider == "credential_chain") {
			if (chain.find("cli") != std::string::npos) {
				builder = SetOption(builder, "use_azure_cli", "true");
			}
			if (chain.find("workload_identity") != std::string::npos) {
				auto token_file = context.GetEnvironmentVariable("AZURE_FEDERATED_TOKEN_FILE");
				auto env_client_id = context.GetEnvironmentVariable("AZURE_CLIENT_ID");
				auto env_tenant_id = context.GetEnvironmentVariable("AZURE_TENANT_ID");
				if (token_file && !token_file->empty()) {
					if (!env_client_id || env_client_id->empty() || !env_tenant_id || env_tenant_id->empty()) {
						ffi::free_engine_builder(builder);
						throw InvalidInputException("Azure workload_identity requires AZURE_CLIENT_ID and "
						                            "AZURE_TENANT_ID in environment.");
					}
					builder = SetOption(builder, "federated_token_file", *token_file);
					builder = SetOption(builder, "azure_client_id", *env_client_id);
					builder = SetOption(builder, "azure_tenant_id", *env_tenant_id);
				}
			}
		} else if (!connection_string.empty() && connection_string != "NULL") {
			auto account_key = ParseFromConnectionString(connection_string, "AccountKey");
			account_name = ParseFromConnectionString(connection_string, "AccountName");
			if (!account_name.empty() && !account_key.empty()) {
				builder = SetOption(builder, "account_key", account_key);
			} else {
				endpoint = ParseFromConnectionString(connection_string, "BlobEndpoint");
				if (account_name.empty()) {
					account_name = ParseAccountNameFromEndpoint(endpoint);
				}
				auto sas_token = ParseFromConnectionString(connection_string, "SharedAccessSignature");
				if (!sas_token.empty()) {
					builder = SetOption(builder, "sas_token", sas_token);
				}
			}
		} else if (provider == "service_principal") {
			if (!client_id.empty()) {
				builder = SetOption(builder, "azure_client_id", client_id);
			}
			if (!client_secret.empty()) {
				builder = SetOption(builder, "azure_client_secret", client_secret);
			}
			if (!tenant_id.empty()) {
				builder = SetOption(builder, "azure_tenant_id", tenant_id);
			}
		} else {
			builder = SetOption(builder, "azure_skip_signature", "true");
		}
		if (account_name == "devstoreaccount1" || connection_string.find("devstoreaccount1") != std::string::npos) {
			builder = SetOption(builder, "use_emulator", "true");
		}
		if (!account_name.empty()) {
			builder = SetOption(builder, "account_name", account_name);
		}
		if (!endpoint.empty()) {
			builder = SetOption(builder, "azure_endpoint", endpoint);
		}
		builder = SetOption(builder, "container_name", bucket);
	}
	return ffi::builder_with_multithreaded_executor(builder, 0, 0);
}

} // namespace

std::shared_ptr<KernelEngine> CreateEngine(Context &context, const std::string &path) {
	auto builder = CreateBuilder(context, path);
	return std::make_shared<KernelEngine>(Unpack(ffi::builder_build(builder)));
}

//===--------------------------------------------------------------------===//
// Schema
//===--------------------------------------------------------------------===//
namespace {

//! Builds columns from the kernel's schema callbacks. A callback must not throw: an exception unwinding through the
//! kernel's frames aborts the process, so errors are recorded and thrown after the visit
struct SchemaVisitorState {
	ffi::SharedExternEngine *engine;
	ColumnMappingMode mode;
	std::map<uintptr_t, std::vector<DeltaColumn>> lists;
	uintptr_t next_id = 1;
	std::string error;
	bool error_is_internal = false;

	void RecordError(const std::string &message) {
		if (error.empty()) {
			error = message;
		}
	}
	std::vector<DeltaColumn> Take(uintptr_t id) {
		auto entry = lists.find(id);
		if (entry == lists.end()) {
			RecordError("Unhandled error in the Delta schema visitor: unknown field list");
			return {};
		}
		auto result = std::move(entry->second);
		lists.erase(entry);
		return result;
	}
	void Append(uintptr_t id, DeltaColumn column) {
		auto entry = lists.find(id);
		if (entry == lists.end()) {
			RecordError("Unhandled error in the Delta schema visitor: unknown field list");
			return;
		}
		entry->second.push_back(std::move(column));
	}
};

//! A value of a field's metadata: a number, a string or a boolean, as text; nothing when absent
std::optional<std::pair<ffi::CMetadataValueKind, std::string>>
FetchMetadata(SchemaVisitorState &state, const ffi::CMetadataMap *metadata, const std::string &key) {
	if (!metadata) {
		return std::nullopt;
	}
	ffi::CMetadataValueKind kind;
	auto result = ffi::get_from_metadata_map(metadata, ToDeltaString(key), &kind, AllocateString, state.engine);
	if (result.tag == ffi::ExternResult<ffi::NullableCvoid>::Tag::Err) {
		auto error = static_cast<ffi::EngineError *>(result.err._0);
		try {
			ThrowKernelError(error);
		} catch (...) {
		}
		return std::nullopt;
	}
	if (!result.ok._0) {
		return std::nullopt;
	}
	auto text = static_cast<std::string *>(result.ok._0);
	auto value = std::move(*text);
	delete text;
	return std::make_pair(kind, std::move(value));
}

void ApplyColumnMapping(SchemaVisitorState &state, const ffi::CMetadataMap *metadata, DeltaColumn &column) {
	auto id = FetchMetadata(state, metadata, "delta.columnMapping.id");
	if (!id) {
		id = FetchMetadata(state, metadata, "parquet.field.id");
	}
	if (id) {
		bool valid = id->first == ffi::CMetadataValueKind::MetadataNumber && !id->second.empty() &&
		             id->second.find_first_not_of("0123456789") == std::string::npos && id->second.size() <= 10;
		int64_t number = valid ? std::stoll(id->second) : -1;
		if (!valid || number > std::numeric_limits<int32_t>::max()) {
			state.RecordError("Column '" + column.name + "' has the column mapping id " + SQLString(id->second) +
			                  ", which is not an integer between 0 and 2147483647");
			return;
		}
		column.field_id = static_cast<int32_t>(number);
	}
	// without the columnMapping feature the protocol ignores the physical names
	auto name = state.mode == ColumnMappingMode::NONE
	                ? std::nullopt
	                : FetchMetadata(state, metadata, "delta.columnMapping.physicalName");
	if (name) {
		if (name->first != ffi::CMetadataValueKind::MetadataString || name->second.empty()) {
			state.RecordError("Column '" + column.name + "' has the physical name " + SQLString(name->second) +
			                  ", which is not a non-empty string");
			return;
		}
		column.physical_name = name->second;
	}
	auto char_varchar = FetchMetadata(state, metadata, "__CHAR_VARCHAR_TYPE_STRING");
	if (char_varchar) {
		if (char_varchar->first != ffi::CMetadataValueKind::MetadataString) {
			state.RecordError("Column '" + column.name + "' has the CHAR/VARCHAR annotation " +
			                  SQLString(char_varchar->second) + ", which is not a string");
			return;
		}
		column.char_varchar_type = char_varchar->second;
	}
}

//! The id of a list element or a map key or value, from the `delta.columnMapping.nested.ids` of the field above
void ApplyNestedFieldIds(SchemaVisitorState &state, const ffi::CMetadataMap *metadata, const DeltaColumn &field,
                         DeltaColumn &container, const std::string &path) {
	if (state.mode == ColumnMappingMode::NONE || field.physical_name.empty()) {
		return;
	}
	std::vector<std::pair<idx_t, std::string>> children;
	if (container.nested == "LIST") {
		children.emplace_back(0, ".element");
	} else if (container.nested == "MAP") {
		children.emplace_back(0, ".key");
		children.emplace_back(1, ".value");
	}
	auto nested_ids = FetchMetadata(state, metadata, "delta.columnMapping.nested.ids");
	for (auto &child : children) {
		auto &child_column = container.children[child.first];
		auto child_path = path + child.second;
		if (nested_ids) {
			auto &nested = nested_ids->second;
			auto needle = "\"" + field.physical_name + child_path + "\":";
			auto pos = nested.find(needle);
			if (pos != std::string::npos) {
				pos += needle.size();
				auto end = pos;
				while (end < nested.size() && nested[end] >= '0' && nested[end] <= '9') {
					end++;
				}
				if (end > pos) {
					auto digits = nested.substr(pos, end - pos);
					if (digits.size() > 10 || std::stoll(digits) > std::numeric_limits<int32_t>::max()) {
						state.RecordError("Column '" + field.name + "' has the nested column mapping id " + digits +
						                  " for '" + field.physical_name + child_path +
						                  "', which is not an integer between 0 and 2147483647");
						return;
					}
					child_column.field_id = static_cast<int32_t>(std::stoll(digits));
				}
			}
		}
		ApplyNestedFieldIds(state, metadata, field, child_column, child_path);
	}
}

//! A list element or a map's key and value without an id of its own gets one derived from the parent's, which the
//! reader schema needs as a key; a file without ids below the container is then matched by position
void FillContainerChildIds(DeltaColumn &column) {
	if (column.nested == "STRUCT") {
		for (auto &child : column.children) {
			FillContainerChildIds(child);
		}
		return;
	}
	if (!column.field_id || (column.nested != "LIST" && column.nested != "MAP")) {
		return;
	}
	for (idx_t i = 0; i < column.children.size(); i++) {
		auto &child = column.children[i];
		if (!child.field_id) {
			child.field_id = i == 0 ? *column.field_id : ~*column.field_id;
			child.field_id_derived = true;
		}
		FillContainerChildIds(child);
	}
}

void VisitTyped(SchemaVisitorState &state, uintptr_t sibling, ffi::KernelStringSlice name, bool nullable,
                const ffi::CMetadataMap *metadata, const std::string &type) {
	DeltaColumn column;
	column.name = FromDeltaString(name);
	column.type = type;
	column.nullable = nullable;
	ApplyColumnMapping(state, metadata, column);
	state.Append(sibling, std::move(column));
}

template <const char *TYPE>
void VisitSimple(void *data, uintptr_t sibling, ffi::KernelStringSlice name, bool nullable,
                 const ffi::CMetadataMap *metadata) {
	VisitTyped(*static_cast<SchemaVisitorState *>(data), sibling, name, nullable, metadata, TYPE);
}

constexpr char TYPE_VARCHAR[] = "VARCHAR";
constexpr char TYPE_BIGINT[] = "BIGINT";
constexpr char TYPE_INTEGER[] = "INTEGER";
constexpr char TYPE_SMALLINT[] = "SMALLINT";
constexpr char TYPE_TINYINT[] = "TINYINT";
constexpr char TYPE_FLOAT[] = "FLOAT";
constexpr char TYPE_DOUBLE[] = "DOUBLE";
constexpr char TYPE_BOOLEAN[] = "BOOLEAN";
constexpr char TYPE_BLOB[] = "BLOB";
constexpr char TYPE_DATE[] = "DATE";
constexpr char TYPE_TIMESTAMPTZ[] = "TIMESTAMP WITH TIME ZONE";
constexpr char TYPE_TIMESTAMP[] = "TIMESTAMP";
constexpr char TYPE_NULL[] = "\"NULL\"";
constexpr char TYPE_VARIANT[] = "VARIANT";
constexpr char TYPE_YEAR_MONTH[] = "INTERVAL_YEAR_MONTH";
constexpr char TYPE_DAY_TIME[] = "INTERVAL_DAY_TIME";

uintptr_t MakeFieldList(void *data, uintptr_t reserve) {
	auto &state = *static_cast<SchemaVisitorState *>(data);
	auto id = state.next_id++;
	state.lists[id].reserve(reserve);
	return id;
}

std::string RefusalMessage(const std::string &path, const std::string &type) {
	return "Column '" + path + "' has the Delta type " + type + ", which DuckDB does not support";
}

void VisitDecimal(void *data, uintptr_t sibling, ffi::KernelStringSlice name, bool nullable,
                  const ffi::CMetadataMap *metadata, uint8_t precision, uint8_t scale) {
	auto &state = *static_cast<SchemaVisitorState *>(data);
	if (precision > 38 || scale > precision) {
		state.RecordError("Column '" + FromDeltaString(name) + "' has the Delta type decimal(" +
		                  std::to_string(precision) + "," + std::to_string(scale) +
		                  "), but Delta decimals have a precision of at most 38");
		return;
	}
	VisitTyped(state, sibling, name, nullable, metadata,
	           "DECIMAL(" + std::to_string(precision) + "," + std::to_string(scale) + ")");
}

void VisitStruct(void *data, uintptr_t sibling, ffi::KernelStringSlice name, bool nullable,
                 const ffi::CMetadataMap *metadata, uintptr_t child_list) {
	auto &state = *static_cast<SchemaVisitorState *>(data);
	DeltaColumn column;
	column.name = FromDeltaString(name);
	column.nullable = nullable;
	column.nested = "STRUCT";
	column.children = state.Take(child_list);
	std::string type = "STRUCT(";
	for (idx_t i = 0; i < column.children.size(); i++) {
		type += (i ? ", " : "") + SQLIdentifier(column.children[i].name) + " " + column.children[i].type;
	}
	column.type = type + ")";
	ApplyColumnMapping(state, metadata, column);
	state.Append(sibling, std::move(column));
}

void VisitArray(void *data, uintptr_t sibling, ffi::KernelStringSlice name, bool nullable,
                const ffi::CMetadataMap *metadata, uintptr_t child_list) {
	auto &state = *static_cast<SchemaVisitorState *>(data);
	auto children = state.Take(child_list);
	if (children.size() != 1) {
		state.RecordError("Delta column '" + FromDeltaString(name) + "' has " + std::to_string(children.size()) +
		                  " child types, expected 1");
		return;
	}
	DeltaColumn column;
	column.name = FromDeltaString(name);
	column.nullable = nullable;
	column.nested = "LIST";
	column.type = children[0].type + "[]";
	column.children = std::move(children);
	column.children[0].name = "element";
	ApplyColumnMapping(state, metadata, column);
	ApplyNestedFieldIds(state, metadata, column, column, "");
	if (state.mode == ColumnMappingMode::ID) {
		FillContainerChildIds(column);
	}
	state.Append(sibling, std::move(column));
}

void VisitMap(void *data, uintptr_t sibling, ffi::KernelStringSlice name, bool nullable,
              const ffi::CMetadataMap *metadata, uintptr_t child_list) {
	auto &state = *static_cast<SchemaVisitorState *>(data);
	auto children = state.Take(child_list);
	if (children.size() != 2) {
		state.RecordError("Delta column '" + FromDeltaString(name) + "' has " + std::to_string(children.size()) +
		                  " child types, expected 2");
		return;
	}
	DeltaColumn column;
	column.name = FromDeltaString(name);
	column.nullable = nullable;
	column.nested = "MAP";
	column.type = "MAP(" + children[0].type + ", " + children[1].type + ")";
	column.children = std::move(children);
	column.children[0].name = "key";
	column.children[1].name = "value";
	ApplyColumnMapping(state, metadata, column);
	ApplyNestedFieldIds(state, metadata, column, column, "");
	if (state.mode == ColumnMappingMode::ID) {
		FillContainerChildIds(column);
	}
	state.Append(sibling, std::move(column));
}

void VisitGeometry(void *data, uintptr_t, ffi::KernelStringSlice name, bool, const ffi::CMetadataMap *,
                   ffi::KernelStringSlice) {
	static_cast<SchemaVisitorState *>(data)->RecordError(RefusalMessage(FromDeltaString(name), "geometry"));
}

void VisitGeography(void *data, uintptr_t, ffi::KernelStringSlice name, bool, const ffi::CMetadataMap *,
                    ffi::KernelStringSlice, ffi::KernelStringSlice) {
	static_cast<SchemaVisitorState *>(data)->RecordError(RefusalMessage(FromDeltaString(name), "geography"));
}

void VisitUserDefined(void *data, uintptr_t, ffi::KernelStringSlice name, bool, const ffi::CMetadataMap *, uintptr_t,
                      ffi::FfiNullableStringMap) {
	static_cast<SchemaVisitorState *>(data)->RecordError(RefusalMessage(FromDeltaString(name), "user-defined type"));
}

} // namespace

std::vector<DeltaColumn> VisitSchema(ffi::SharedExternEngine *engine, ffi::SharedSchema *schema,
                                     ColumnMappingMode mode) {
	SchemaVisitorState state;
	state.engine = engine;
	state.mode = mode;
	ffi::EngineSchemaVisitor visitor;
	std::memset(&visitor, 0, sizeof(visitor));
	visitor.data = &state;
	visitor.make_field_list = MakeFieldList;
	visitor.visit_struct = VisitStruct;
	visitor.visit_array = VisitArray;
	visitor.visit_map = VisitMap;
	visitor.visit_decimal = VisitDecimal;
	visitor.visit_string = VisitSimple<TYPE_VARCHAR>;
	visitor.visit_long = VisitSimple<TYPE_BIGINT>;
	visitor.visit_integer = VisitSimple<TYPE_INTEGER>;
	visitor.visit_short = VisitSimple<TYPE_SMALLINT>;
	visitor.visit_byte = VisitSimple<TYPE_TINYINT>;
	visitor.visit_float = VisitSimple<TYPE_FLOAT>;
	visitor.visit_double = VisitSimple<TYPE_DOUBLE>;
	visitor.visit_boolean = VisitSimple<TYPE_BOOLEAN>;
	visitor.visit_binary = VisitSimple<TYPE_BLOB>;
	visitor.visit_date = VisitSimple<TYPE_DATE>;
	visitor.visit_timestamp = VisitSimple<TYPE_TIMESTAMPTZ>;
	visitor.visit_timestamp_ntz = VisitSimple<TYPE_TIMESTAMP>;
	visitor.visit_void = VisitSimple<TYPE_NULL>;
	visitor.visit_variant = VisitSimple<TYPE_VARIANT>;
	visitor.visit_interval_year_month = VisitSimple<TYPE_YEAR_MONTH>;
	visitor.visit_interval_day_time = VisitSimple<TYPE_DAY_TIME>;
	visitor.visit_geometry = VisitGeometry;
	visitor.visit_geography = VisitGeography;
	visitor.visit_user_defined = VisitUserDefined;
	auto root = ffi::visit_schema(schema, &visitor);
	if (!state.error.empty()) {
		throw InvalidInputException(state.error);
	}
	return state.Take(root);
}

std::string WrittenType(const DeltaColumn &column) {
	if (column.nested == "STRUCT") {
		std::string type = "STRUCT(";
		for (idx_t i = 0; i < column.children.size(); i++) {
			auto &child = column.children[i];
			type += (i ? ", " : "") + SQLIdentifier(child.WrittenName()) + " " + WrittenType(child);
		}
		return type + ")";
	}
	if (column.nested == "LIST") {
		return WrittenType(column.children[0]) + "[]";
	}
	if (column.nested == "MAP") {
		return "MAP(" + WrittenType(column.children[0]) + ", " + WrittenType(column.children[1]) + ")";
	}
	return column.type;
}

//===--------------------------------------------------------------------===//
// Snapshots
//===--------------------------------------------------------------------===//
const DeltaColumn *DeltaTable::FindColumn(const std::string &name) const {
	for (auto &column : columns) {
		if (column.name == name) {
			return &column;
		}
	}
	for (auto &column : columns) {
		if (Lower(column.name) == Lower(name)) {
			return &column;
		}
	}
	return nullptr;
}

bool DeltaTable::HasWriterFeature(const std::string &feature) const {
	return std::find(writer_features.begin(), writer_features.end(), feature) != writer_features.end();
}

namespace {

//! "char(5)" / "varchar(5)", or nothing for another annotation
bool ParseCharVarcharWidth(const std::string &declared, idx_t &width, bool &is_char) {
	auto lower = Lower(declared);
	std::string prefix;
	if (StartsWith(lower, "char(")) {
		prefix = "char(";
		is_char = true;
	} else if (StartsWith(lower, "varchar(")) {
		prefix = "varchar(";
		is_char = false;
	} else {
		return false;
	}
	if (!EndsWith(lower, ")")) {
		return false;
	}
	auto digits = lower.substr(prefix.size(), lower.size() - prefix.size() - 1);
	if (digits.empty() || digits.size() > 9 || digits.find_first_not_of("0123456789") != std::string::npos) {
		return false;
	}
	width = std::stoull(digits);
	return true;
}

void CollectWidthBounds(const std::vector<DeltaColumn> &columns, std::vector<std::string> &path,
                        std::vector<StringWidthBound> &result) {
	for (auto &column : columns) {
		path.push_back(column.name);
		idx_t width;
		bool is_char;
		if (column.type == "VARCHAR" && ParseCharVarcharWidth(column.char_varchar_type, width, is_char)) {
			result.push_back({path, width, is_char});
		}
		if (column.nested == "STRUCT") {
			CollectWidthBounds(column.children, path, result);
		}
		path.pop_back();
	}
}

struct ProtocolState {
	int32_t min_reader = 0;
	std::vector<std::string> writer_features;
};

ProtocolState ReadProtocol(ffi::SharedSnapshot *snapshot) {
	ProtocolState result;
	auto protocol = ffi::snapshot_get_protocol(snapshot);
	ffi::visit_protocol(
	    protocol, &result,
	    [](ffi::NullableCvoid context, int32_t min_reader, int32_t) {
		    static_cast<ProtocolState *>(context)->min_reader = min_reader;
	    },
	    [](ffi::NullableCvoid context, bool is_reader, ffi::KernelStringSlice name) {
		    if (!is_reader) {
			    static_cast<ProtocolState *>(context)->writer_features.push_back(FromDeltaString(name));
		    }
	    });
	ffi::free_protocol(protocol);
	return result;
}

std::map<std::string, std::string> ReadProperties(ffi::SharedSnapshot *snapshot) {
	std::map<std::string, std::string> result;
	ffi::visit_metadata_configuration(
	    snapshot, &result, [](ffi::NullableCvoid context, ffi::KernelStringSlice key, ffi::KernelStringSlice value) {
		    (*static_cast<std::map<std::string, std::string> *>(context))[FromDeltaString(key)] =
		        FromDeltaString(value);
	    });
	return result;
}

struct LogTail {
	std::vector<std::string> locations;
	std::vector<ffi::FfiLogPath> entries;
};

LogTail MakeLogTail(const Value &log_tail) {
	LogTail result;
	auto type = log_tail.GetLogicalType();
	if (type.GetTypeId() != LogicalTypeId::LIST) {
		throw InvalidInputException("log_tail must be a list");
	}
	struct Entry {
		std::string location;
		int64_t timestamp;
		uint64_t size;
	};
	std::vector<Entry> entries;
	for (idx_t i = 0; i < log_tail.GetChildCount(); i++) {
		auto item = log_tail.GetChild(i);
		auto item_type = item.GetLogicalType();
		if (item_type.GetTypeId() != LogicalTypeId::STRUCT) {
			throw InvalidInputException("log_tail must be a list of structs");
		}
		Entry entry {std::string(), 0, 0};
		bool has_location = false, has_timestamp = false, has_size = false;
		for (idx_t f = 0; f < item_type.GetStructChildCount(); f++) {
			auto name = item_type.GetStructChildName(f);
			auto field = item.GetChild(f);
			if (field.IsNull()) {
				continue;
			}
			if (name == "file_name") {
				entry.location = field.ToText();
				has_location = !entry.location.empty();
			} else if (name == "timestamp") {
				entry.timestamp = std::stoll(field.ToText());
				has_timestamp = true;
			} else if (name == "file_size") {
				entry.size = std::stoull(field.ToText());
				has_size = true;
			}
		}
		if (!has_location || !has_timestamp || !has_size) {
			throw InvalidInputException("Invalid log_path struct: " + item.ToText());
		}
		entries.push_back(std::move(entry));
	}
	// the kernel takes the tail newest first
	std::reverse(entries.begin(), entries.end());
	result.locations.reserve(entries.size());
	for (auto &entry : entries) {
		result.locations.push_back(entry.location);
	}
	for (idx_t i = 0; i < entries.size(); i++) {
		result.entries.push_back({ToDeltaString(result.locations[i]), entries[i].timestamp, entries[i].size});
	}
	return result;
}

std::shared_ptr<KernelSnapshot> BuildSnapshot(Context &context, const std::string &path, KernelEngine &engine,
                                              const SnapshotOptions &options, std::optional<uint64_t> version) {
	ffi::ExclusiveSnapshotBuilder *builder;
	bool incremental = false;
	if (options.previous && (!version || *version >= options.previous->version)) {
		incremental = true;
		builder = Unpack(ffi::get_snapshot_builder_from(options.previous->snapshot->snapshot, engine.engine));
	} else {
		builder = Unpack(ffi::get_snapshot_builder(ToDeltaString(path), engine.engine));
	}
	if (version) {
		builder = ffi::snapshot_builder_with_version(builder, *version);
	}
	if (options.log_tail) {
		auto tail = MakeLogTail(*options.log_tail);
		builder = Unpack(ffi::snapshot_builder_with_log_tail(builder, {tail.entries.data(), tail.entries.size()}));
	}
	if (options.max_catalog_version && *options.max_catalog_version >= 0) {
		builder = ffi::snapshot_builder_with_max_catalog_version(builder,
		                                                         static_cast<uint64_t>(*options.max_catalog_version));
	}
	DeltaLog(context, LogLevel::LOG_DEBUG, "delta.DeltaMultiFileList",
	         "Loading snapshot for '" + path + "': version=" + (version ? std::to_string(*version) : "HEAD") +
	             ", log_tail=" + (options.log_tail ? "true" : "false") +
	             ", incremental=" + (incremental ? "true" : "false"));
	auto result = ffi::snapshot_builder_build(builder);
	if (result.tag == ffi::ExternResult<ffi::SharedSnapshot *>::Tag::Err) {
		try {
			ThrowKernelError(result.err._0);
		} catch (IOException &ex) {
			if (IsMissingMaxCatalogVersion(ex.what())) {
				throw InvalidInputException(
				    "Table at '" + path +
				    "' is a catalog-managed Delta table: reading it directly from storage would skip "
				    "commits that are only tracked by the catalog. Attach the catalog that owns it instead (e.g. "
				    "ATTACH '<catalog>' AS <name> (TYPE unity_catalog)) and query it through that catalog.");
			}
			throw;
		}
	}
	return std::make_shared<KernelSnapshot>(result.ok._0);
}

std::shared_ptr<DeltaTable> MakeTable(const std::string &path, std::shared_ptr<KernelEngine> engine,
                                      std::shared_ptr<KernelSnapshot> snapshot) {
	auto table = std::make_shared<DeltaTable>();
	table->path = path;
	table->engine = std::move(engine);
	table->snapshot = std::move(snapshot);
	auto raw = table->snapshot->snapshot;
	table->version = ffi::version(raw);
	table->properties = ReadProperties(raw);
	auto protocol = ReadProtocol(raw);
	table->writer_features = protocol.writer_features;
	table->catalog_managed =
	    table->HasWriterFeature("catalogManaged") || table->HasWriterFeature("catalogOwned-preview");
	bool column_mapping =
	    protocol.min_reader == 2 || (protocol.min_reader == 3 && table->HasWriterFeature("columnMapping"));
	if (column_mapping) {
		auto mode = table->properties.find("delta.columnMapping.mode");
		if (mode != table->properties.end()) {
			if (mode->second == "id") {
				table->mapping_mode = ColumnMappingMode::ID;
			} else if (mode->second == "name") {
				table->mapping_mode = ColumnMappingMode::NAME;
			}
		}
	}
	auto schema = ffi::logical_schema(raw);
	try {
		table->columns = VisitSchema(table->engine->engine, schema, table->mapping_mode);
	} catch (...) {
		ffi::free_schema(schema);
		throw;
	}
	ffi::free_schema(schema);
	if (ffi::get_partition_column_count(raw) > 0) {
		auto iterator = ffi::get_partition_columns(raw);
		while (ffi::string_slice_next(
		    iterator, &table->partition_columns, [](ffi::NullableCvoid context, ffi::KernelStringSlice slice) {
			    static_cast<std::vector<std::string> *>(context)->push_back(FromDeltaString(slice));
		    })) {
		}
		ffi::free_string_slice_data(iterator);
	}
	return table;
}

} // namespace

std::vector<StringWidthBound> DeltaTable::GetStringWidthBounds() const {
	std::vector<StringWidthBound> result;
	std::vector<std::string> path;
	CollectWidthBounds(columns, path, result);
	return result;
}

void RejectFutureTimestamp(Context &context, int64_t timestamp_ms) {
	auto rows = QueryInTransaction(context, "SELECT epoch_ms(get_current_timestamp())");
	auto now_ms = std::stoll(rows[0][0].ToText());
	if (timestamp_ms > now_ms) {
		throw InvalidInputException("Delta time travel does not accept future timestamp " +
		                            FormatTimestamp(timestamp_ms * 1000) + "+00: that is later than now (" +
		                            FormatTimestamp(now_ms * 1000) + "+00)");
	}
}

uint64_t ResolveTimestamp(Context &context, const DeltaTable &head, int64_t timestamp_ms) {
	RejectFutureTimestamp(context, timestamp_ms);
	auto commit = Unpack(ffi::latest_version_as_of(head.snapshot->snapshot, head.engine->engine, timestamp_ms,
	                                               ffi::FfiHistoryCommitType::Recreatable));
	DeltaLog(context, LogLevel::LOG_DEBUG, "delta.TimeTravel",
	         "Timestamp " + FormatTimestamp(timestamp_ms * 1000) + "+00 resolved to version " +
	             std::to_string(commit.version) + " committed at " + FormatTimestamp(commit.timestamp * 1000) +
	             "+00; head is version " + std::to_string(head.version) + " for '" + head.path + "'");
	return commit.version;
}

std::shared_ptr<DeltaTable> LoadTable(Context &context, const std::string &raw_path, const SnapshotOptions &options) {
	auto path = ToDeltaPath(context, raw_path);
	CheckFileAccess(context, path);
	auto engine = options.previous ? options.previous->engine : CreateEngine(context, path);
	auto version = options.time_travel.version;
	if (options.time_travel.timestamp_ms) {
		RejectFutureTimestamp(context, *options.time_travel.timestamp_ms);
		auto head = MakeTable(path, engine, BuildSnapshot(context, path, *engine, options, std::nullopt));
		auto resolved = ResolveTimestamp(context, *head, *options.time_travel.timestamp_ms);
		if (resolved == head->version) {
			return head;
		}
		version = resolved;
	}
	auto table = MakeTable(path, engine, BuildSnapshot(context, path, *engine, options, version));
	if (version && table->version != *version) {
		throw InvalidInputException("Snapshot version does not match requested version");
	}
	return table;
}

//===--------------------------------------------------------------------===//
// Kernel expressions
//===--------------------------------------------------------------------===//
namespace {

struct ExpressionVisitorState {
	Factory *factory;
	std::map<uintptr_t, std::vector<KernelExpression>> lists;
	uintptr_t next_id = 1;
	std::string error;

	std::vector<KernelExpression> Take(uintptr_t id) {
		auto entry = lists.find(id);
		if (entry == lists.end()) {
			if (error.empty()) {
				error = "Unhandled error in the Delta expression visitor: unknown list";
			}
			return {};
		}
		auto result = std::move(entry->second);
		lists.erase(entry);
		return result;
	}
	void Append(uintptr_t id, KernelExpression expression) {
		auto entry = lists.find(id);
		if (entry == lists.end()) {
			if (error.empty()) {
				error = "Unhandled error in the Delta expression visitor: unknown list";
			}
			return;
		}
		entry->second.push_back(std::move(expression));
	}
};

ExpressionVisitorState &State(void *data) {
	return *static_cast<ExpressionVisitorState *>(data);
}

void AppendLiteral(void *data, uintptr_t sibling, Value value) {
	KernelExpression expression;
	expression.kind = "literal";
	expression.literal = std::move(value);
	State(data).Append(sibling, std::move(expression));
}

void AppendOperator(void *data, uintptr_t sibling, const std::string &kind, uintptr_t child_list) {
	KernelExpression expression;
	expression.kind = kind;
	expression.children = State(data).Take(child_list);
	State(data).Append(sibling, std::move(expression));
}

template <class T>
void VisitLiteral(void *data, uintptr_t sibling, T value) {
	AppendLiteral(data, sibling, Value::Create(*State(data).factory, value));
}

template <const char *KIND>
void VisitOperator(void *data, uintptr_t sibling, uintptr_t child_list) {
	AppendOperator(data, sibling, KIND, child_list);
}

constexpr char OP_AND[] = "AND";
constexpr char OP_OR[] = "OR";
constexpr char OP_NOT[] = "NOT";
constexpr char OP_IS_NULL[] = "IS NULL";
constexpr char OP_TO_JSON[] = "to_json";
constexpr char OP_LT[] = "<";
constexpr char OP_GT[] = ">";
constexpr char OP_EQ[] = "=";
constexpr char OP_DISTINCT[] = "IS DISTINCT FROM";
constexpr char OP_IN[] = "IN";
constexpr char OP_ADD[] = "+";
constexpr char OP_MINUS[] = "-";
constexpr char OP_MULTIPLY[] = "*";
constexpr char OP_DIVIDE[] = "/";
constexpr char OP_COALESCE[] = "coalesce";
constexpr char OP_ARRAY[] = "list_value";
constexpr char OP_STRUCT[] = "struct_pack";

} // namespace

static std::vector<KernelExpression>
RunExpressionVisitor(Factory &factory, const std::function<uintptr_t(ffi::EngineExpressionVisitor &)> &visit) {
	ExpressionVisitorState state;
	state.factory = &factory;
	ffi::EngineExpressionVisitor visitor;
	std::memset(&visitor, 0, sizeof(visitor));
	visitor.data = &state;
	visitor.make_field_list = [](void *data, uintptr_t reserve) -> uintptr_t {
		auto &state = State(data);
		auto id = state.next_id++;
		state.lists[id].reserve(reserve);
		return id;
	};
	visitor.visit_literal_int = VisitLiteral<int32_t>;
	visitor.visit_literal_long = VisitLiteral<int64_t>;
	visitor.visit_literal_short = VisitLiteral<int16_t>;
	visitor.visit_literal_byte = VisitLiteral<int8_t>;
	visitor.visit_literal_float = VisitLiteral<float>;
	visitor.visit_literal_double = VisitLiteral<double>;
	visitor.visit_literal_bool = VisitLiteral<bool>;
	visitor.visit_literal_string = [](void *data, uintptr_t sibling, ffi::KernelStringSlice value) {
		AppendLiteral(data, sibling, Value::Create(*State(data).factory, varchar_t(FromDeltaString(value))));
	};
	visitor.visit_literal_timestamp = [](void *data, uintptr_t sibling, int64_t value) {
		AppendLiteral(data, sibling, Value::Create(*State(data).factory, timestamp_tz_t {value}));
	};
	visitor.visit_literal_timestamp_ntz = [](void *data, uintptr_t sibling, int64_t value) {
		AppendLiteral(data, sibling, Value::Create(*State(data).factory, timestamp_t {value}));
	};
	visitor.visit_literal_date = [](void *data, uintptr_t sibling, int32_t value) {
		AppendLiteral(data, sibling, Value::Create(*State(data).factory, date_t {value}));
	};
	visitor.visit_literal_interval_year_month = [](void *data, uintptr_t sibling, int32_t months) {
		AppendLiteral(data, sibling, Value::Create(*State(data).factory, interval_t {months, 0, 0}));
	};
	visitor.visit_literal_interval_day_time = [](void *data, uintptr_t sibling, int64_t micros) {
		AppendLiteral(data, sibling, Value::Create(*State(data).factory, interval_t {0, 0, micros}));
	};
	visitor.visit_literal_binary = [](void *data, uintptr_t sibling, const uint8_t *buffer, uintptr_t len) {
		AppendLiteral(data, sibling,
		              Value::Create(*State(data).factory,
		                            blob_t(reinterpret_cast<const char *>(buffer), static_cast<uint32_t>(len))));
	};
	visitor.visit_literal_decimal = [](void *data, uintptr_t sibling, int64_t value_ms, uint64_t value_ls,
	                                   uint8_t precision, uint8_t scale) {
		if (precision > 38 || scale > precision) {
			State(data).error = "Delta decimal literal has precision " + std::to_string(precision) + " and scale " +
			                    std::to_string(scale) + ": Delta decimals have a precision of at most 38";
			return;
		}
		AppendLiteral(data, sibling,
		              Value::CreateDecimal(*State(data).factory, int128_t {value_ls, value_ms}, precision, scale));
	};
	visitor.visit_literal_null = [](void *data, uintptr_t sibling, uint8_t, uint8_t, uint8_t) {
		KernelExpression expression;
		expression.kind = "null";
		State(data).Append(sibling, std::move(expression));
	};
	visitor.visit_literal_struct = [](void *data, uintptr_t sibling, uintptr_t fields, uintptr_t values) {
		auto names = State(data).Take(fields);
		KernelExpression expression;
		expression.kind = OP_STRUCT;
		expression.children = State(data).Take(values);
		for (idx_t i = 0; i < names.size() && i < expression.children.size(); i++) {
			expression.children[i].name = names[i].literal ? names[i].literal->ToText() : names[i].ToString();
		}
		State(data).Append(sibling, std::move(expression));
	};
	visitor.visit_literal_array = VisitOperator<OP_ARRAY>;
	visitor.visit_literal_map = [](void *data, uintptr_t sibling, uintptr_t keys, uintptr_t values) {
		KernelExpression expression;
		expression.kind = "map";
		auto key_list = State(data).Take(keys);
		auto value_list = State(data).Take(values);
		for (idx_t i = 0; i < key_list.size() && i < value_list.size(); i++) {
			expression.children.push_back(std::move(key_list[i]));
			expression.children.push_back(std::move(value_list[i]));
		}
		State(data).Append(sibling, std::move(expression));
	};
	visitor.visit_and = VisitOperator<OP_AND>;
	visitor.visit_or = VisitOperator<OP_OR>;
	visitor.visit_not = VisitOperator<OP_NOT>;
	visitor.visit_is_null = VisitOperator<OP_IS_NULL>;
	visitor.visit_to_json = VisitOperator<OP_TO_JSON>;
	visitor.visit_parse_json = [](void *data, uintptr_t sibling, uintptr_t child_list, ffi::SharedSchema *) {
		AppendOperator(data, sibling, "parse_json", child_list);
	};
	visitor.visit_map_to_struct = [](void *data, uintptr_t sibling, uintptr_t child_list,
	                                 const ffi::FfiMapToStructOptions *) {
		AppendOperator(data, sibling, "map_to_struct", child_list);
	};
	visitor.visit_lt = VisitOperator<OP_LT>;
	visitor.visit_gt = VisitOperator<OP_GT>;
	visitor.visit_eq = VisitOperator<OP_EQ>;
	visitor.visit_distinct = VisitOperator<OP_DISTINCT>;
	visitor.visit_in = VisitOperator<OP_IN>;
	visitor.visit_add = VisitOperator<OP_ADD>;
	visitor.visit_minus = VisitOperator<OP_MINUS>;
	visitor.visit_multiply = VisitOperator<OP_MULTIPLY>;
	visitor.visit_divide = VisitOperator<OP_DIVIDE>;
	visitor.visit_coalesce = VisitOperator<OP_COALESCE>;
	visitor.visit_array = VisitOperator<OP_ARRAY>;
	visitor.visit_struct_expr = VisitOperator<OP_STRUCT>;
	visitor.visit_column = [](void *data, uintptr_t sibling, const ffi::KernelStringSlice *parts, uintptr_t count) {
		KernelExpression expression;
		expression.kind = "column";
		for (uintptr_t i = 0; i < count; i++) {
			expression.name += (i ? "." : "") + FromDeltaString(parts[i]);
		}
		State(data).Append(sibling, std::move(expression));
	};
	visitor.visit_struct_patch_expr = [](void *data, uintptr_t sibling, uintptr_t input_path, uintptr_t prepended,
	                                     uintptr_t patches, uintptr_t appended) {
		auto &state = State(data);
		KernelExpression expression;
		expression.kind = "transform";
		auto prepend = state.Take(prepended);
		if (!prepend.empty()) {
			KernelExpression op;
			op.kind = "prepend";
			op.children = std::move(prepend);
			expression.children.push_back(std::move(op));
		}
		for (auto &patch : state.Take(patches)) {
			expression.children.push_back(std::move(patch));
		}
		auto append = state.Take(appended);
		if (!append.empty()) {
			KernelExpression op;
			op.kind = "append";
			op.children = std::move(append);
			expression.children.push_back(std::move(op));
		}
		auto path = state.Take(input_path);
		if (path.size() > 1) {
			state.error = "Expected zero or one input path for struct patch expression";
			return;
		}
		if (!path.empty()) {
			expression.name = path[0].name;
		}
		state.Append(sibling, std::move(expression));
	};
	visitor.visit_field_patch = [](void *data, uintptr_t sibling, ffi::KernelStringSlice field_name,
	                               uintptr_t insertions, bool keep_input, bool optional) {
		auto &state = State(data);
		KernelExpression expression;
		expression.kind = "field";
		expression.name = FromDeltaString(field_name);
		expression.keep_input = keep_input;
		expression.optional = optional;
		if (insertions) {
			expression.children = state.Take(insertions);
		}
		state.Append(sibling, std::move(expression));
	};
	visitor.visit_opaque_expr = [](void *data, uintptr_t sibling, ffi::SharedOpaqueExpressionOp *op,
	                               uintptr_t child_list) {
		ffi::free_kernel_opaque_expression_op(op);
		AppendOperator(data, sibling, "opaque", child_list);
	};
	visitor.visit_opaque_pred = [](void *data, uintptr_t sibling, ffi::SharedOpaquePredicateOp *op,
	                               uintptr_t child_list) {
		ffi::free_kernel_opaque_predicate_op(op);
		AppendOperator(data, sibling, "opaque", child_list);
	};
	visitor.visit_unknown = [](void *data, uintptr_t sibling, ffi::KernelStringSlice name) {
		KernelExpression expression;
		expression.kind = "unknown";
		expression.name = FromDeltaString(name);
		State(data).Append(sibling, std::move(expression));
	};
	auto root = visit(visitor);
	if (!state.error.empty()) {
		throw IOException("Failed to read an expression of the Delta kernel: " + state.error);
	}
	return state.Take(root);
}

std::vector<KernelExpression> VisitKernelExpression(Factory &factory, const ffi::Expression *expression) {
	return RunExpressionVisitor(factory, [&](ffi::EngineExpressionVisitor &visitor) {
		return ffi::visit_expression_ref(expression, &visitor);
	});
}

std::vector<KernelExpression> VisitKernelExpression(Factory &factory, ffi::SharedExpression *expression) {
	return RunExpressionVisitor(
	    factory, [&](ffi::EngineExpressionVisitor &visitor) { return ffi::visit_expression(&expression, &visitor); });
}

std::vector<KernelExpression> VisitKernelPredicate(Factory &factory, ffi::SharedPredicate *predicate) {
	return RunExpressionVisitor(
	    factory, [&](ffi::EngineExpressionVisitor &visitor) { return ffi::visit_predicate(&predicate, &visitor); });
}

std::string KernelExpression::ToString() const {
	auto join = [&](const std::string &separator) {
		std::string result;
		for (idx_t i = 0; i < children.size(); i++) {
			result += (i ? separator : "") + children[i].ToString();
		}
		return result;
	};
	if (kind == "literal") {
		return literal->ToSQLString();
	}
	if (kind == "null") {
		return "NULL";
	}
	if (kind == "column") {
		return SQLIdentifier(name);
	}
	if (kind == "AND" || kind == "OR") {
		return "(" + join(" " + kind + " ") + ")";
	}
	if (kind == "NOT") {
		return "(NOT " + join("") + ")";
	}
	if (kind == "IS NULL") {
		return "(" + join("") + " IS NULL)";
	}
	if (children.size() == 2 && (kind == "<" || kind == ">" || kind == "=" || kind == "IS DISTINCT FROM" ||
	                             kind == "+" || kind == "-" || kind == "*" || kind == "/" || kind == "IN")) {
		return "(" + children[0].ToString() + " " + kind + " " + children[1].ToString() + ")";
	}
	if (kind == "struct_pack") {
		std::string result = "struct_pack(";
		for (idx_t i = 0; i < children.size(); i++) {
			result += (i ? ", " : "") +
			          (children[i].name.empty() ? std::string() : SQLString(children[i].name) + " := ") +
			          children[i].ToString();
		}
		return result + ")";
	}
	if (kind == "map") {
		std::string result = "{";
		for (idx_t i = 0; i + 1 < children.size(); i += 2) {
			result += (i ? ", " : "") + children[i].ToString() + "=" + children[i + 1].ToString();
		}
		return result + "}";
	}
	if (kind == "transform") {
		return "delta_kernel_transform_expression(" + join(", ") +
		       (name.empty() ? std::string() : ", (input_path = " + SQLIdentifier(name) + ")") + ")";
	}
	if (kind == "field" || kind == "prepend" || kind == "append") {
		auto result = "delta_transform_op(" + join(", ") + (children.empty() ? "" : ", ") +
		              "(keep_input = " + (keep_input ? "true" : "false") +
		              "), (field_name = " + (kind == "field" ? SQLString(name) : std::string("NULL")) +
		              "), (kind = " + SQLString(kind) + ")";
		return result + ")";
	}
	if (kind == "unknown") {
		return "delta_kernel_unknown(" + SQLString(name) + ")";
	}
	if (kind == "opaque") {
		return "delta_kernel_opaque_expression(" + join(", ") + ")";
	}
	return kind + "(" + join(", ") + ")";
}

} // namespace delta_v2
