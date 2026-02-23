//===----------------------------------------------------------------------===//
// 最简 CSV TableFunction + StorageExtension（教学用）
//===----------------------------------------------------------------------===//
//
// TableFunction scan_minimal_csv(path)：在 SQL 里显式传路径，适合临时读文件。
// StorageExtension csv_storage：ATTACH 目录后按表名访问，不在 SQL 里写具体文件名。
//
//===----------------------------------------------------------------------===//

#include "minimal_csv_extension.hpp"
#include "duckdb/common/exception_format_value.hpp"
#include "duckdb/common/file_system.hpp"
#include "duckdb/common/string_util.hpp"
#include "duckdb/function/table_function.hpp"
#include "duckdb/main/client_context.hpp"
#include "duckdb/parser/parsed_data/create_view_info.hpp"
#include "duckdb/parser/parsed_data/attach_info.hpp"
#include "duckdb/main/attached_database.hpp"
#include "duckdb/catalog/default/default_generator.hpp"
#include "duckdb/catalog/catalog_transaction.hpp"
#include "duckdb/catalog/duck_catalog.hpp"
#include "duckdb/catalog/catalog_entry/duck_schema_entry.hpp"
#include "duckdb/catalog/catalog_entry/view_catalog_entry.hpp"
#include "duckdb/main/config.hpp"
#include "duckdb/storage/storage_extension.hpp"
#include "duckdb/transaction/duck_transaction_manager.hpp"

namespace duckdb {

// ---------------------------------------------------------------------------
// [1] Bind 阶段：确定输出列（名字 + 类型），并产生供后续阶段使用的 BindData
// ---------------------------------------------------------------------------

struct MinimalCsvBindData : public TableFunctionData {
	string file_path;
	vector<string> column_names;
};

static unique_ptr<FunctionData> MinimalCsvBind(ClientContext &context, TableFunctionBindInput &input,
                                                vector<LogicalType> &return_types, vector<string> &names) {
	// 参数：一个 VARCHAR，表示 CSV 文件路径
	if (input.inputs.empty()) {
		throw BinderException("scan_minimal_csv(path) requires one argument: path to CSV file");
	}
	const auto &path_value = input.inputs[0];
	string path = path_value.GetValue<string>();

	// 打开文件，读取第一行作为表头
	auto &fs = FileSystem::GetFileSystem(context);
	auto handle = fs.OpenFile(path, FileFlags::FILE_FLAGS_READ);
	if (!handle) {
		throw IOException("Cannot open file: %s", path);
	}
	string header_line = handle->ReadLine();
	handle->Close();

	// 简单按逗号分割列名（教学用，不做引号/转义处理）
	vector<string> col_names = StringUtil::Split(header_line, ',');
	if (col_names.empty()) {
		throw IOException("CSV file has no header: %s", path);
	}

	auto result = make_uniq<MinimalCsvBindData>();
	result->file_path = std::move(path);
	result->column_names = std::move(col_names);

	// 输出：所有列均为 VARCHAR
	for (const auto &name : result->column_names) {
		names.push_back(StringUtil::Trim(name));
		return_types.push_back(LogicalType::VARCHAR);
	}

	return std::move(result);
}

// ---------------------------------------------------------------------------
// [2] InitGlobal 阶段：创建全局状态（本示例中仅保存文件路径，实际可在此时打开文件）
// ---------------------------------------------------------------------------

struct MinimalCsvGlobalState : public GlobalTableFunctionState {
	explicit MinimalCsvGlobalState(string path_p) : file_path(std::move(path_p)) {}
	string file_path;
	unique_ptr<FileHandle> file_handle;
	bool initialized = false;
};

static unique_ptr<GlobalTableFunctionState> MinimalCsvInitGlobal(ClientContext &context, TableFunctionInitInput &input) {
	auto &bind_data = input.bind_data->Cast<MinimalCsvBindData>();
	return make_uniq<MinimalCsvGlobalState>(bind_data.file_path);
}

// ---------------------------------------------------------------------------
// [3] InitLocal 阶段：本示例单线程扫描，不需要每线程状态，传 nullptr 即可
// ---------------------------------------------------------------------------
// 若需要多线程并行读，可在此为每个线程创建 LocalState（例如各自打开文件并 seek 到不同偏移）

// ---------------------------------------------------------------------------
// [4] Scan 阶段：每次调用填充一个 DataChunk（最多 STANDARD_VECTOR_SIZE 行）
// ---------------------------------------------------------------------------

static void MinimalCsvScan(ClientContext &context, TableFunctionInput &data_p, DataChunk &output) {
	auto &bind_data = data_p.bind_data->Cast<MinimalCsvBindData>();
	auto &gstate = data_p.global_state->Cast<MinimalCsvGlobalState>();

	// 首次进入时打开文件并跳过表头
	if (!gstate.initialized) {
		auto &fs = FileSystem::GetFileSystem(context);
		gstate.file_handle = fs.OpenFile(gstate.file_path, FileFlags::FILE_FLAGS_READ);
		if (!gstate.file_handle) {
			throw IOException("Cannot open file: %s", gstate.file_path);
		}
		// 跳过 header
		(void)gstate.file_handle->ReadLine();
		gstate.initialized = true;
	}

	idx_t count = 0;
	const idx_t max_rows = STANDARD_VECTOR_SIZE;

	while (count < max_rows) {
		string line = gstate.file_handle->ReadLine();
		if (line.empty()) {
			break;
		}
		vector<string> values = StringUtil::Split(line, ',');
		// 列数不足时用空字符串补齐，多于则忽略
		for (idx_t c = 0; c < bind_data.column_names.size(); c++) {
			string cell = (c < values.size()) ? StringUtil::Trim(values[c]) : string("");
			output.data[c].SetValue(count, Value(cell));
		}
		count++;
	}

	output.SetCardinality(count);
}

// ---------------------------------------------------------------------------
// [StorageExtension] 按表名访问 CSV，不在 SQL 里写具体文件名
// ---------------------------------------------------------------------------
// 使用：ATTACH '/path/to/dir' AS csv_db (TYPE csv_storage);
//       SELECT * FROM csv_db.main.sales;   -- 自动对应 sales.csv
// ---------------------------------------------------------------------------

class CsvStorageDefaultGenerator : public DefaultGenerator {
public:
	CsvStorageDefaultGenerator(Catalog &catalog, SchemaCatalogEntry &schema, vector<string> table_names_p,
	                          unordered_map<string, string> table_paths_p)
	    : DefaultGenerator(catalog), schema(schema), table_names(std::move(table_names_p)),
	      table_paths(std::move(table_paths_p)) {}

	unique_ptr<CatalogEntry> CreateDefaultEntry(ClientContext &context, const string &entry_name) override {
		auto it = table_paths.find(entry_name);
		if (it == table_paths.end()) {
			return nullptr;
		}
		const string &path = it->second;
		auto result = make_uniq<CreateViewInfo>();
		result->schema = DEFAULT_SCHEMA;
		result->view_name = entry_name;
		result->sql =
		    StringUtil::Format("SELECT * FROM scan_minimal_csv(%s)", SQLString(path));
		auto view_info = CreateViewInfo::FromSelect(context, std::move(result));
		return make_uniq_base<CatalogEntry, ViewCatalogEntry>(catalog, schema, *view_info);
	}

	vector<string> GetDefaultEntries() override {
		return table_names;
	}

private:
	SchemaCatalogEntry &schema;
	vector<string> table_names;
	unordered_map<string, string> table_paths;
};

static unique_ptr<Catalog> CsvStorageAttach(optional_ptr<StorageExtensionInfo>, ClientContext &context,
                                            AttachedDatabase &db, const string &, AttachInfo &info,
                                            AttachOptions &) {
	string dir_path = info.path;
	// 使用内存库，不创建 .duckdb 文件
	info.path = ":memory:";
	auto catalog = make_uniq<DuckCatalog>(db);
	catalog->Initialize(false);

	// 列出目录下所有 .csv 文件，表名 = 文件名（去掉 .csv）
	vector<string> table_names;
	unordered_map<string, string> table_paths;
	auto &fs = FileSystem::GetFileSystem(context);
	bool ok = fs.ListFiles(dir_path, [&](const string &filename, bool is_dir) {
		if (is_dir) {
			return;
		}
		if (!StringUtil::CIEquals(fs.ExtractExtension(filename), "csv")) {
			return;
		}
		string base = fs.ExtractBaseName(filename);
		if (base.empty()) {
			return;
		}
		table_names.push_back(base);
		table_paths[base] = fs.JoinPath(dir_path, filename);
	});
	if (!ok) {
		throw IOException("Cannot list directory for CSV storage: %s", dir_path);
	}

	auto system_transaction = CatalogTransaction::GetSystemTransaction(db.GetDatabase());
	auto &schema = catalog->GetSchema(system_transaction, DEFAULT_SCHEMA);
	auto &duck_schema = schema.Cast<DuckSchemaEntry>();
	auto &catalog_set = duck_schema.GetCatalogSet(CatalogType::VIEW_ENTRY);
	auto default_generator =
	    make_uniq<CsvStorageDefaultGenerator>(*catalog, schema, std::move(table_names), std::move(table_paths));
	catalog_set.SetDefaultGenerator(std::move(default_generator));

	return std::move(catalog);
}

static unique_ptr<TransactionManager> CsvStorageCreateTransactionManager(optional_ptr<StorageExtensionInfo>,
                                                                       AttachedDatabase &db, Catalog &) {
	return make_uniq<DuckTransactionManager>(db);
}

// ---------------------------------------------------------------------------
// 注册 TableFunction + StorageExtension
// ---------------------------------------------------------------------------

static void LoadInternal(ExtensionLoader &loader) {
	// 表函数：必须在 SQL 里写路径
	TableFunction scan_fn("scan_minimal_csv", {LogicalType::VARCHAR}, MinimalCsvScan, MinimalCsvBind,
	                      MinimalCsvInitGlobal, nullptr);
	loader.RegisterFunction(scan_fn);

	// 存储扩展：ATTACH 后按表名访问，不依赖具体文件名
	auto storage_ext = make_shared_ptr<StorageExtension>();
	storage_ext->attach = CsvStorageAttach;
	storage_ext->create_transaction_manager = CsvStorageCreateTransactionManager;
	StorageExtension::Register(DBConfig::GetConfig(loader.GetDatabaseInstance()), "csv_storage", storage_ext);
}

void MinimalCsvExtension::Load(ExtensionLoader &loader) {
	LoadInternal(loader);
}

std::string MinimalCsvExtension::Name() {
	return "minimal_csv";
}

std::string MinimalCsvExtension::Version() const {
	return "0.0.1";
}

} // namespace duckdb

extern "C" {

DUCKDB_CPP_EXTENSION_ENTRY(minimal_csv, loader) {
	duckdb::LoadInternal(loader);
}
}
