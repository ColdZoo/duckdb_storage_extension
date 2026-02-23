# minimal_csv：最简自定义文件格式扫描扩展（教学用）

本扩展演示**如何用最低成本让 DuckDB 扫描你的自定义文件格式**：实现一个 **TableFunction**，提供 `bind`、`init_global`、`scan` 三个回调即可（`init_local` 可选）；同时演示 **StorageExtension**：挂载目录后按表名访问，无需在 SQL 里写具体文件名。

## 重要区分：TableFunction vs StorageExtension

| 方式 | 用途 | 复杂度 | 典型用法 |
|------|------|--------|----------|
| **TableFunction** | 把「一个数据源」当作一张表来读 | 低 | `SELECT * FROM my_scan('path/to/file')` |
| **StorageExtension** | 挂载「一整个数据库后端」（含 Catalog、事务） | 高 | `ATTACH 'path' AS mydb (TYPE my_storage)` |

- 若你只想让 DuckDB **能 scan 你的文件格式**（例如自定义二进制格式、专有格式），用 **TableFunction** 即可，本示例就是这一种。
- **StorageExtension** 适用于你要替换/扩展整个存储引擎、多表、事务等场景；Parquet 扩展本身也是通过 TableFunction（`read_parquet` / `parquet_scan`）提供扫描能力，而不是 StorageExtension。

---

## 扩展分发：让用户在不重新编译 DuckDB 的情况下使用

本扩展既可以**静态链接**进 DuckDB（随源码一起编译），也可以做成 **Loadable Extension**（`.duckdb_extension` 动态库），让用户**不重新编译 DuckDB** 即可使用。

### 1. 构建 Loadable 扩展

在 DuckDB 源码根目录配置并编译时，`extension/minimal_csv/CMakeLists.txt` 中已包含 `build_loadable_extension`，会生成 loadable 扩展：

- **产物**：`<build_dir>/extension/minimal_csv/minimal_csv.duckdb_extension`（或当前平台对应目录）。
- **本地仓库**：若启用 `duckdb_local_extension_repo`，扩展还会被复制到本地仓库目录（默认 `<build_dir>/repository`），并按 `版本/平台/扩展名.duckdb_extension` 组织，便于本地 `INSTALL`。

用户只要拿到与**当前 DuckDB 版本和平台一致**的 `minimal_csv.duckdb_extension` 文件即可使用。

### 2. 用户如何加载（不重新编译 DuckDB）

**方式 A：按路径加载（适合开发或内部分发）**

```sql
-- 从文件路径加载（需与当前 DuckDB 版本、平台匹配）
LOAD '/path/to/minimal_csv.duckdb_extension';
```

**方式 B：从本地扩展目录安装后再加载**

若你把 `.duckdb_extension` 放到 DuckDB 的本地扩展目录（例如 `~/.duckdb/extensions/<version>/<platform>/`），或通过本地仓库脚本部署好了，用户可以：

```sql
INSTALL '/path/to/minimal_csv.duckdb_extension';  -- 安装到本地扩展目录
LOAD 'minimal_csv';                               -- 按名字加载
```

**方式 C：从扩展仓库安装（若你提供 HTTP 仓库）**

若你搭建了类似 DuckDB 官方的扩展仓库（URL 形如 `http://your-registry/<version>/<platform>/minimal_csv.duckdb_extension`），可设置自定义仓库后安装：

```sql
SET custom_extension_repository='http://your-registry/';
INSTALL 'minimal_csv';  -- 从仓库下载并安装
LOAD 'minimal_csv';
```

更多扩展目录与仓库约定见仓库根目录下的 `extension/ExtensionDistribution.md`。

### 3. 版本与平台兼容性

- **版本**：Loadable 扩展与 DuckDB 主程序**版本强绑定**（通常为编译时的 git tag 或版本号）。用户需使用与扩展编译时相同（或兼容）的 DuckDB 版本。
- **平台**：扩展是按操作系统与架构编译的（如 `osx_arm64`、`linux_amd64`），需与运行环境一致。
- **总结**：分发时需为每个「DuckDB 版本 + 平台」提供对应的 `minimal_csv.duckdb_extension`，用户即可在不重新编译 DuckDB 的前提下通过 `LOAD` 或 `INSTALL` + `LOAD` 使用 TableFunction 与 StorageExtension。

---

## 如何构建并启用（开发者）

当前仓库的 `extension/extension_config.cmake` 已包含 `duckdb_extension_load(minimal_csv)`，直接编译 DuckDB 即可将本扩展**静态链接**并自动加载。

若你使用自定义配置（例如 `extension_config_local.cmake`），在其中添加：

```cmake
duckdb_extension_load(minimal_csv)
```

---

## 使用方式

### TableFunction：按路径扫描

加载扩展后（静态链接时默认已加载），可调用表函数：

```sql
-- 假设 data.csv 第一行为表头，逗号分隔
SELECT * FROM scan_minimal_csv('data.csv');
```

- **参数**：一个 `VARCHAR`，表示 CSV 文件路径。
- **输出**：第一行解析为列名，所有列类型为 `VARCHAR`；之后每行按逗号分割填充行（教学用，未处理引号/转义）。

### StorageExtension：按表名访问（不写具体文件名）

```sql
LOAD 'minimal_csv';   -- 若为 loadable 扩展且未静态链接

ATTACH '/path/to/csv_dir' AS csv_db (TYPE csv_storage);

-- 目录下 sales.csv 暴露为表名 sales，无需在 SQL 里写文件名
SELECT * FROM csv_db.main.sales;
```

---

## Catalog 与事务在本扩展中的实现

StorageExtension 需要提供两件事：**Catalog**（挂载后有哪些 schema、表）和**事务管理器**（TransactionManager）。本示例采用「最小实现」：复用 DuckDB 内置的 Catalog 与事务实现，只做「按表名动态生成 View」。

### Catalog 的实现

- **谁提供 Catalog**：`CsvStorageAttach` 在 ATTACH 时被调用，创建并返回一个 **`DuckCatalog`**（`make_uniq<DuckCatalog>(db)`），并执行 `Initialize(false)`（不加载内置类型/函数等，仅空壳）。
- **表从哪来**：不真实建表，而是给 `main` schema 的 **VIEW_ENTRY** 设置一个 **DefaultGenerator**（`CsvStorageDefaultGenerator`）。  
  - 当用户查询 `csv_db.main.sales` 时，Catalog 在 VIEW_ENTRY 里找不到名为 `sales` 的条目，会问 DefaultGenerator「有没有默认的 `sales`？」  
  - Generator 根据 ATTACH 时扫描目录得到的「表名 → 绝对路径」映射，若有 `sales`，则**按需**创建一个 **View**，其 SQL 为 `SELECT * FROM scan_minimal_csv('<sales.csv 的绝对路径>')`，路径用 `SQLString` 转义。  
  - 因此「表」实际上是**动态生成的 View**，底层仍调用 TableFunction `scan_minimal_csv`，但路径由扩展在 ATTACH 时根据目录和表名决定，**用户 SQL 里只写表名**。
- **小结**：Catalog = DuckDB 自带的 `DuckCatalog`；「表」= 由 DefaultGenerator 按表名即时生成的 View，View 内部调用 `scan_minimal_csv(路径)`。

### 事务的实现

- **谁提供事务管理器**：`CsvStorageCreateTransactionManager` 在 ATTACH 后被调用，返回 **`DuckTransactionManager`**（`make_uniq<DuckTransactionManager>(db)`），即 DuckDB 内置的只读/读写事务管理器。
- **本扩展的用法**：我们只做只读 CSV 目录挂载，不写 WAL、不写元数据，因此直接复用 `DuckTransactionManager` 即可满足「在事务里查 View」的需求。若未来要做自己的持久化或写操作，可在此处返回自定义的 `TransactionManager` 实现。
- **小结**：事务 = DuckDB 自带的 `DuckTransactionManager`，本示例没有自定义事务逻辑。

---

## 代码结构（TableFunction 三个回调）

1. **Bind**（`MinimalCsvBind`）  
   解析文件路径，打开文件读第一行作为表头，确定输出列名和列类型，并创建 `MinimalCsvBindData`（如 `file_path`、`column_names`）供后续使用。

2. **InitGlobal**（`MinimalCsvInitGlobal`）  
   创建全局状态 `MinimalCsvGlobalState`，保存文件路径（以及后续可选的已打开句柄）。本示例中文件在第一次 Scan 时再打开。

3. **Scan**（`MinimalCsvScan`）  
   按需打开文件、跳过表头，然后逐行读取，按逗号分割，填充 `DataChunk`（每批最多 `STANDARD_VECTOR_SIZE` 行），直到文件结束。

若要支持多线程扫描，可实现 **InitLocal**，为每个线程维护独立的文件偏移或句柄，并在 Scan 中使用 `LocalTableFunctionState`。

---

## 换成你自己的文件格式

- 在 **Bind** 里：根据路径或参数确定 schema（列名 + 类型），必要时读一点文件头。
- 在 **InitGlobal / InitLocal** 里：打开文件或连接，保存到 state。
- 在 **Scan** 里：从你的格式解码出一批行，写入 `output.data[col_idx].SetValue(row_idx, Value(...))`，最后 `output.SetCardinality(count)`。

这样 DuckDB 就能用 `SELECT * FROM your_scan('your_file.xxx')` 扫描你的格式，并与其它 SQL 算子组合使用。
