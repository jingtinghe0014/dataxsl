# MDB Reader

`mdb_reader` 读取本地 Microsoft Access `.mdb` 文件，一次作业读取一张表；接入 `main.py` / `python -m dataxsl` 的 **1 个读进程 + N 个写进程** 模型。`.accdb` 扩展名也允许，具体文件版本和数据类型取决于 ODBC 驱动，本次真实文件验证使用 `.mdb`。

## 安装

Python 3.12+，在项目目录执行：

```bash
python -m pip install -e '.[mdb]'
```

`pyodbc>=5.1,<6` 是可选依赖；只使用其他连接器时无需安装它。安装 wheel 时可使用 `python -m pip install './dataxsl-1.1.1-py3-none-any.whl[mdb]'`，但 wheel 必须是包含 MDB Reader 的新构建。

### Windows

安装与 Python 位数一致的 Microsoft Access ODBC 驱动。运行下面的命令查看已注册名称：

```bash
python -c "import pyodbc; print(pyodbc.drivers())"
```

支持 `Microsoft Access Driver (*.mdb, *.accdb)` 或 `Microsoft Access Driver (*.mdb)`；默认自动选择，也可在配置中显式指定 driver。连接使用 readonly=True。安装 Python 的 pyodbc 包不会自动安装 Access ODBC 驱动。参见 [pyodbc 官方 Access 连接说明](https://github.com/mkleehammer/pyodbc/wiki/Connecting-to-Microsoft-Access)。

### macOS / Linux

macOS：

```bash
brew install mdbtools unixodbc
python -m pip install -e '.[mdb]'
```

macOS 会自动尝试 Homebrew 的 `/opt/homebrew/opt/mdbtools/lib/odbc/libmdbodbcW.dylib` 和 `/usr/local/opt/mdbtools/lib/odbc/libmdbodbcW.dylib`。其他安装位置可用 driver 显式配置。

Linux 需安装 unixODBC 和 MDBTools ODBC 驱动。Debian / Ubuntu 可使用：

```bash
sudo apt-get install unixodbc mdbtools odbc-mdbtools
python -m pip install -e '.[mdb]'
```

`mdbtools` 命令行工具不能替代 ODBC 驱动包。包名和安装路径以发行版为准，参见 [Debian 驱动文件列表](https://packages.debian.org/en/trixie/amd64/odbc-mdbtools/filelist) 和 [Ubuntu 驱动包](https://packages.ubuntu.com/en/noble/libs/odbc-mdbtools)。

### 统一驱动配置

三个平台均通过 pyodbc 访问文件，`driver` 统一使用 `"auto"`，无需在同一份 Job 中配置平台专属路径。解析优先级为：

1. 显式填写的 `reader.parameter.driver` 驱动名或库路径。
2. `driver` 为 `"auto"`、null 或省略时，读取环境变量 `DATAXSL_MDB_DRIVER`；空值或 `auto` 继续自动检测。
3. 查找已注册驱动：Windows 优先 Access，macOS / Linux 优先 MDBToolsW、MDBTools Unicode、MDBTools、MDBToolsODBC。
4. 未找到注册项时，macOS 查找 Homebrew 库；Linux 按当前 Python 架构查找 multiarch、lib64、lib、local 下的 ODBC 库，并尝试系统动态库查找。优先 Unicode 库 `libmdbodbcW`，其次 `libmdbodbc`。

非标准部署可以在环境中指定驱动，不必修改 Job，例如：

```bash
export DATAXSL_MDB_DRIVER=/usr/lib/x86_64-linux-gnu/odbc/libmdbodbcW.so
```

也可在 JSON 中设置 `"driver": "MDBTools"` 或实际库文件绝对路径。显式路径不存在时直接报错，不自动切换其他驱动。自动检测仅负责定位驱动，系统仍需安装匹配 Python 架构的驱动及依赖。

MDBTools 驱动按只读方式打开文件，但不支持 SQL_ATTR_ACCESS_MODE，因此连接时不传 readonly 参数。其 DBQ 解析不支持花括号包裹路径，Reader 为它单独生成连接串，并拒绝含分号、花括号和控制字符的路径。password 和 query_timeout 不适用于该后端，配置时明确报错。参见 [MDBTools ODBC 实现](https://github.com/mdbtools/mdbtools/blob/dev/src/odbc/odbc.c) 和 [只读文件打开实现](https://github.com/mdbtools/mdbtools/blob/dev/src/sql/mdbsql.c)。

## Reader 配置

```json
{
  "name": "mdb_reader",
  "parameter": {
    "path": "${input_path}",
    "table": "Products",
    "driver": "auto",
    "chunk_size": 1000,
    "use_cols": [0, 1, 2, 3, 4]
  }
}
```

| 参数 | 说明 |
| --- | --- |
| path | 必填，现有 `.mdb` / `.accdb` 文件路径；相对路径相对于启动工作目录 |
| table | 必填，完整表名；允许空格/中文，不要附加 SQL 引号；不接受含方括号的表名 |
| chunk_size | 每批最多行数，默认 1000，必须为正整数 |
| driver | 默认 `auto`，兼容 null；可填写已注册驱动名或库路径；自动模式支持环境变量 DATAXSL_MDB_DRIVER |
| password | 可选，Access ODBC 文件密码，可用 ENC(...)；MDBTools 不支持此配置 |
| connect_timeout | 连接超时秒数，默认 10；实际支持程度由驱动决定 |
| query_timeout | 可选正整数，查询超时秒数；缺省使用驱动默认；MDBTools 不支持此配置 |
| use_cols | 可选，表字段的零基位置索引，按列表顺序输出；缺省保留所有字段 |
| column | 可选，index/type/format 类型声明；index 指 use_cols 之后的输出位置，不改变输出顺序 |

需要在 Reader 转换时可配置：

```json
"column": [
  {"index": 0, "type": "string"},
  {"index": 3, "type": "decimal"}
]
```

默认保留 ODBC 返回的原生类型，包括 int、str、Decimal、datetime、bool 和 None，不做逐单元格类型转换；DataFrame 使用 object dtype。空字符串不改为 NULL，整行空值也不删除。为减轻单个读进程负担，可将转换仅配置在 Writer 的 column_types 中，不重复在两端转换。与现有 Writer 一样，输出字段和目标字段按位置对应。

## 完整配置和运行

提供三种目标库配置，默认读取样例 Products 表的 5 列：

- [MDB → MySQL](../examples/mdb-to-mysql.json)
- [MDB → PostgreSQL](../examples/mdb-to-postgresql.json)
- [MDB → Oracle](../examples/mdb-to-oracle.json)

运行 MySQL 示例：

```bash
# 设置 DB_HOST / DB_USER / DB_PASSWORD / DB_NAME，先创建目标表。
python main.py -job examples/test_products.json \
  -p input_path=tests/data/mdb/sample20261130.mdb -p source_table=Products
```

MySQL 测试目标表：

```sql
CREATE TABLE etl_mdb_products (
    product_id BIGINT,
    product_code VARCHAR(100),
    product_name VARCHAR(255),
    list_price DECIMAL(19,4),
    is_active BOOLEAN
);
```

PostgreSQL 示例使用 public schema，可按同一列顺序创建对应表；Oracle 将普通名称折叠为大写，使用 NUMBER、VARCHAR2 和 NUMBER(1) 对应列。其他 MDB 表需同时调整 Reader.use_cols 与 Writer.column，工具不会自动建表或根据名称建立字段映射。Job 不包含 MDB 路径与目标库以外的额外数据映射。

## 执行和边界

- validate 校验 JSON Schema、文件存在性、驱动可用性和索引格式，不连接文件。表存在性、字段宽度和索引越界在读进程 prepare_read 中确认；此时 Writer.pre_sql 已执行，主流程顺序不变。
- 只在读进程内创建连接和游标，执行一次 SELECT * FROM [table]。使用 fetchmany 分批，接收的每批 DataFrame 放入现有阻塞队列；不使用 fetchall，不预读整表，连接不跨进程传递。
- 短批次或空批次结束读取。MDBTools 1.0.1 在尾批次已消耗 EOF 后再次 fetch 可能重新扫描，Reader 在短批次后立即结束，防止重复读取。
- Reader 不发送结束标记，由执行器发送 N 个标记。成功、异常和取消均关闭游标和连接；不支持驱动查询超时的本地读取由现有监督进程负责取消后的退出期限。
- 错误消息不包含密码、连接串或原始字段值；转换错误报告读取序号和输出列索引。序号是本次扫描的一基行序，不是稳定主键，未声明排序。
- 当前不支持任意查询 SQL、表联接、筛选条件、数据库写入、分片或异步模型。复杂 Access 字段、加密数据库和链接表依赖驱动能力，未作为本次验证范围；MDBTools 不提供密码认证支持。

## 验证

```bash
PYTHONPATH=src python -B -m unittest discover -s tests/unit -p test_mdb.py -v
```

2026-12-04：23 项 MDB 测试通过。使用本地 sample20261130.mdb 在 macOS 实测 Customers 4 行、Products 4 行、Orders 5 行、OrderDetails 8 行，读取前后源文件 SHA-256 相同。覆盖尾批次、选列、类型、错误清理，以及真实 1 读 + 2 写进程的正常/失败路径；目标写入为临时文件，未连接业务数据库。驱动测试覆盖三平台注册名选择、环境变量与显式配置优先级、Linux x86_64/ARM64 multiarch、lib64/local 路径、系统库查找和缺失路径报错。Windows 与 Linux 使用模拟驱动及路径测试，尚未在对应系统实机联调。
