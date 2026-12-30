# TXT Reader

`txt_reader` 按行读取一个本地、无表头的分隔文本文件。它按源字段索引选列、调序和转换类型，再将每批数据交给 Writer。同步多进程版支持 MySQL、PostgreSQL、Oracle 和 StarRocks。

## 快速上手

使用 [TXT → MySQL 配置](examples/txt-to-mysql.json) 和 [两行样本](examples/txt-demo.txt) 可以验证前导零、日期转换和空字段处理。样本的四列依次为产品代码、名称、金额和业务日期。

```text
000027|示例产品甲|1250.50|20241231
000028|示例产品乙||20250101
```

**1. 准备测试表。** 在 MySQL 测试库执行一次建表语句。

```sql
CREATE TABLE etl_txt_demo (
    product_code VARCHAR(20) NOT NULL,
    biz_date DATE NOT NULL,
    amount DECIMAL(18, 2)
);
```

**2. 运行作业。** 使用 Python 3.12 或更高版本。在当前终端设置 `DB_HOST`、`DB_USER`、`DB_PASSWORD` 和 `DB_NAME` 环境变量。示例连接端口为 `3306`，如需调整，请修改 JSON 中的整数参数 `db_config.port`。从项目根目录执行以下命令。

```bash
python -m pip install -e .
python main.py -job docs/examples/txt-to-mysql.json \
  -p input_path=docs/examples/txt-demo.txt
```

**3. 核对结果。** Reader 按索引 `0, 3, 2` 输出，跳过产品名称。Writer 按位置写入 `product_code, biz_date, amount`。首次导入空表后，查询应返回两行。

```sql
SELECT product_code, biz_date, amount
FROM etl_txt_demo
ORDER BY product_code;
```

| product_code | biz_date | amount |
| --- | --- | ---: |
| `000027` | 2024-12-31 | 1250.50 |
| `000028` | 2025-01-01 | NULL |

两个示例都使用 `INSERT`，不会自动清表或去重。重复运行可能产生重复记录或触发唯一键冲突。

## Reader 配置

以下片段对应 `job.content[0].reader`。若要按原顺序读取全部字段并保留字符串，直接省略 `column`。

```json
{
  "name": "txt_reader",
  "parameter": {
    "path": "${input_path}",
    "fieldDelimiter": "|",
    "encode": "utf-8",
    "chunk_size": 1000,
    "column": [
      {"index": 0, "type": "string"},
      {"index": 3, "type": "date", "format": "yyyyMMdd"},
      {"index": 2, "type": "decimal"}
    ]
  }
}
```

| `reader.parameter` 参数 | 默认值 | 说明 |
| --- | --- | --- |
| `path` | 必填 | 单个已有文件。相对路径以命令启动目录为准。支持 `${input_path}` 等模板变量。 |
| `fieldDelimiter` | 必填 | 非空字符串，支持多个字符，不能包含回车或换行。JSON 中制表符写成 `"\t"`，SOH 写成 `"\u0001"`。 |
| `encode` | `utf-8` | Python 支持的文本编码，如 `gbk`。UTF-8 文件开头的 BOM 自动去除。 |
| `chunk_size` | `1000` | 每批最多输出的记录数，必须为正整数。最后不足一批也会输出。 |
| `column` | 全部源字段 | 指定时必须是非空数组。输出顺序由数组顺序决定。 |
| `column[].index` | 每项必填 | 源字段位置，从 0 开始。可使用整数或数字字符串。`0` 和 `"00"` 视为重复索引。 |
| `column[].type` | `string` | 目标类型。代码和编号建议保留为字符串，避免丢失前导零。 |
| `column[].format` | 随类型变化 | 声明时必须同时提供 `type`。用于解析日期或时间，例如 `yyyyMMdd`。 |

### 文本解析规则

- 第一条非空行就是数据，并决定文件的字段总数。后续非空行即使只选取部分列，也必须有相同的字段总数。
- 按字面值切分，不解析正则表达式、CSV 引号或转义。字段包含分隔符时，即使加上引号也会被切开。每条记录必须独占一行。
- 跳过空行，保留字符串中的空格。连续分隔符和行末分隔符产生的空字段转为 `None`，写入 MySQL 时为 `NULL`。`NA` 和 `NULL` 这类字面文本仍是字符串。

### 类型转换

| 类型 | 转换规则 |
| --- | --- |
| `string` | 保留原文，包括前导零和两侧空格。 |
| `int`、`integer` | 只接受整数值，带非零小数部分时会报错。 |
| `float`、`double`、`decimal` | 前两者转为浮点数，`decimal` 转为 `Decimal`，适合金额。 |
| `boolean` | 真值为 `true/1/yes/y/t`，假值为 `false/0/no/n/f`，忽略大小写和两侧空格。 |
| `date`、`time` | 默认格式分别为 `yyyy-MM-dd`、`HH:mm:ss`。 |
| `datetime`、`timestamp` | 默认格式为 `yyyy-MM-dd HH:mm:ss`。日期和时间也可使用 Python `strptime` 格式。 |

## TPA 示例：SOH 分隔的 16 列文件

[TPA → MySQL 配置](examples/txt-tpa-to-mysql.json) 使用 `"fieldDelimiter": "\u0001"`，对应文件中的单个 SOH 控制字符。若写成 `"\\u0001"`，程序会查找反斜杠开头的六个普通字符。

准备好本地业务文件和目标表 `etl_east2_jrcpxxb_tpa`，设置上述四个数据库环境变量。此示例的 MySQL 端口为 `3308`。业务文件需自行提供，`input_dir` 指向日期目录的上一级。

```bash
python main.py -job docs/examples/txt-tpa-to-mysql.json \
  -p input_dir=tests/data/east/tpa -p bizDate=20241231
```

该命令读取 `tests/data/east/tpa/20241231/000027-JRCPXXB-20241231.txt`。示例中的 `bizDate` 只用于拼接路径。根据日期来源，选择以下一种映射。

| 日期来源 | Reader 选择的索引 | Writer 处理 |
| --- | --- | --- |
| 文件末列（示例默认） | 0 到 15 | 直接将第 16 列写入 `CJRQ`，保留八位日期字符串。 |
| 作业参数 | 0 到 14 | 在 `writer.parameter` 中增加 `"additive_attr": {"CJRQ": "${bizDate}"}`，将日期追加到末尾。 |

两种方式的 `writer.parameter.column` 都是 16 列，最后一列为 `CJRQ`。TXT 输出列名是数字索引，追加名为 `CJRQ` 的常量不会覆盖索引 15。若同时保留文件日期并追加日期，就会得到 17 列。

## 校验与排错

主进程在执行 Writer 的 `pre_sql` 前检查配置、文件、第一条非空记录的字段数、选列范围和已知的读写列数。读进程再从头逐行读取，检查行宽并转换类型。**空文件不会产生数据批次，但仍可能执行 `pre_sql`。** 若自行增加清表 SQL，后续读取失败不会恢复已清空的数据或撤销已提交的批次。

| 报错 | 检查方法 |
| --- | --- |
| `Text column index exceeds source width` | 检查分隔符及首条记录，最大索引必须小于源字段数。 |
| `Text row width changed` | 按报错行号检查多余或缺失的分隔符，包括行末的分隔符。 |
| `Text conversion failed` | 行号从 1 开始并计入空行，源索引从 0 开始。核对该位置的值、`type` 和 `format`。 |
| `Source/target column count mismatch` | 检查选取的字段数加上追加字段数是否等于 Writer 的目标列数。 |
