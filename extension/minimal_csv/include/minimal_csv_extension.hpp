//===----------------------------------------------------------------------===//
//                         DuckDB
//
// minimal_csv_extension.hpp
//
// 教学用最简扩展：通过 TableFunction 让 DuckDB 扫描自定义文件格式（此处为 CSV）。
// 要让 DuckDB 能 scan 你的文件格式，最低成本做法是 TableFunction（bind + init + scan），
// 而不是 StorageExtension（StorageExtension 用于挂载整个数据库后端）。
//===----------------------------------------------------------------------===//

#pragma once

#include "duckdb.hpp"

namespace duckdb {

class MinimalCsvExtension : public Extension {
public:
	void Load(ExtensionLoader &loader) override;
	std::string Name() override;
	std::string Version() const override;
};

} // namespace duckdb
