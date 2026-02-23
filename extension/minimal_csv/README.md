# minimal_csv：最简自定义文件格式扫描扩展（教学用）

本扩展演示**如何用最低成本让 DuckDB 扫描你的自定义文件格式**：实现一个 **TableFunction**，提供 `bind`、`init_global`、`scan` 三个回调即可（`init_local` 可选）。

## 重要区分：TableFunction vs StorageExtension

| 方式 | 用途 | 复杂度 | 典型用法 |
|------|------|--------|----------|
| **TableFunction** | 把「一个数据源」当作一张表来读 | 低 | `SELECT * FROM my_scan('path/to/file')` |
| **StorageExtension** | 挂载「一整个数据库后端」（含 Catalog、事务） | 高 | `ATTACH 'path' AS mydb (TYPE my_storage)` |

- 若你只想让 DuckDB **能 scan 你的文件格式**（例如自定义二进制格式、专有格式），用 **TableFunction** 即可，本示例就是这一种。
- **StorageExtension** 适用于你要替换/扩展整个存储引擎、多表、事务等场景；Parquet 扩展本身也是通过 TableFunction（`read_parquet` / `parquet_scan`）提供扫描能力，而不是 StorageExtension。

## 如何构建并启用

当前仓库的 `extension/extension_config.cmake` 已包含 `duckdb_extension_load(minimal_csv)`，直接编译 DuckDB 即可将本扩展静态链接并自动加载。

若你使用自定义配置（例如 `extension_config_local.cmake`），在其中添加：

```cmake
duckdb_extension_load(minimal_csv)
```

## 使用方式

加载扩展后（静态链接时默认已加载），可调用表函数：

```sql
-- 假设 data.csv 第一行为表头，逗号分隔
SELECT * FROM scan_minimal_csv('data.csv');
```

- **参数**：一个 `VARCHAR`，表示 CSV 文件路径。
- **输出**：第一行解析为列名，所有列类型为 `VARCHAR`；之后每行按逗号分割填充行（教学用，未处理引号/转义）。

## 代码结构（三个回调）

1. **Bind**（`MinimalCsvBind`）  
   解析文件路径，打开文件读第一行作为表头，确定输出列名和列类型，并创建 `MinimalCsvBindData`（如 `file_path`、`column_names`）供后续使用。

2. **InitGlobal**（`MinimalCsvInitGlobal`）  
   创建全局状态 `MinimalCsvGlobalState`，保存文件路径（以及后续可选的已打开句柄）。本示例中文件在第一次 Scan 时再打开。

3. **Scan**（`MinimalCsvScan`）  
   按需打开文件、跳过表头，然后逐行读取，按逗号分割，填充 `DataChunk`（每批最多 `STANDARD_VECTOR_SIZE` 行），直到文件结束。

若要支持多线程扫描，可实现 **InitLocal**，为每个线程维护独立的文件偏移或句柄，并在 Scan 中使用 `LocalTableFunctionState`。

## 换成你自己的文件格式

- 在 **Bind** 里：根据路径或参数确定 schema（列名 + 类型），必要时读一点文件头。
- 在 **InitGlobal / InitLocal** 里：打开文件或连接，保存到 state。
- 在 **Scan** 里：从你的格式解码出一批行，写入 `output.data[col_idx].SetValue(row_idx, Value(...))`，最后 `output.SetCardinality(count)`。

这样 DuckDB 就能用 `SELECT * FROM your_scan('your_file.xxx')` 扫描你的格式，并与其它 SQL 算子组合使用。
