# dataxsl
personal ETL tool transfers data from one medium to another.

离线数据转换工具。`main.py` 使用简单多进程模型；后续 `main_async.py` 实现进程隔离、协程调度与线程读写结合的异步混合模型。

已确认的编码目标：

- `main.py`：一条流水线，1 个读进程 + N 个写进程，不按 channel 分片。
- `main_async.py`：`channel=C` 控制最多 C 个独立通道进程；每通道有本地事件循环、有界 `asyncio.Queue`、1 个读线程和 N 个写线程。协程操作队列，线程执行实际读写；通过队列背压和唤醒协调负载。
- `parallel=N` 只计算写入单元。第一版固定 N，队列不自动扩缩线程。
- 分片仅在异步模型中调度：文件暂按单通道，数据库按主键或辅助键分片；分片数量与通道进程数独立。

## Git 分支与发布

`main` 保存最新已合并的代码。每次更新从同步后的 `main` 创建独立分支，完成测试后合并回 `main`。发布时从合并后的提交创建 `releaseX.Y.Z` 分支，后续开发继续从 `main` 开始。已发布的分支保留原提交。

- `release1.0.0` 保留本次调整前的远程 `main`（`8ec5c95`）。
- `release1.1.3` 包含 TXT Reader、配置示例和打包依赖。

以下以 1.1.4 为例。开始更新时执行第一组命令，分支名可按实际任务调整。

```bash
git switch main
git pull --ff-only origin main
git switch -c update/1.1.4
git push -u origin update/1.1.4
```

在更新分支上提交代码，更新 `src/dataxsl/__init__.py` 中的版本号并运行测试。推送最新提交后，向 `main` 提交合并请求。合并完成且确认 `main` 指向待发布提交后，创建发布分支。

```bash
git switch main
git pull --ff-only origin main
git branch release1.1.4 main
git push -u origin release1.1.4
```

## 架构文档

- [多进程模型架构方案](docs/architecture-multiprocess.md)：单条流水线的执行流程、插件、配置与改进计划。
- [异步混合模型架构方案](docs/architecture-async.md)：通道进程、非阻塞调度、逐批线程读写、故障处理及编码验收清单。

## 多进程版运行与验证

运行环境要求 **Python 3.12 及以上版本**，安装包通过 `python_requires >=3.12` 声明最低版本。当前回归验证环境为 Python 3.12.7。

```bash
python -m pip install -e .
# 设置 DB_HOST / DB_USER / DB_PASSWORD / DB_NAME 后使用公开示例。
python main.py -job examples/excel-to-mysql.json -p input_path=/path/to/input.xlsx -p biz_date=2026-09-17
PYTHONPATH=src python -B -m unittest discover -s tests/unit -t . -v
```

当前可用链路为 Excel / TXT / REST API / MDB → MySQL / PostgreSQL / Oracle / StarRocks。多进程版已加入严格校验、故障退出、资源清理和读写列数检查（字段按位置对应）；异步版仍处于规划阶段。数据库操作按批次提交，失败不会撤销此前已提交的批次。

### TXT 分隔文本读取

`txt_reader` 逐行读取无表头的本地文本，支持自定义分隔符、按源索引选列和调序、类型转换及分批输出。默认使用 UTF-8，每批最多 1000 行。省略 `column` 时按原顺序读取全部字段。

先按 [TXT Reader 使用说明](docs/txt-reader.md) 创建测试表并设置数据库环境变量，再用[配套样本](docs/examples/txt-demo.txt)运行 [TXT → MySQL 示例](docs/examples/txt-to-mysql.json)。

```bash
python main.py -job docs/examples/txt-to-mysql.json \
  -p input_path=docs/examples/txt-demo.txt
```

[TPA → MySQL 示例](docs/examples/txt-tpa-to-mysql.json) 使用 SOH 分隔符 `"\u0001"`，将 16 个源字段按位置写入目标表。末列已包含 `CJRQ`，无需再用 `additive_attr` 追加日期。

### StarRocks 写入

`starrocks_writer` 使用 Stream Load，每个写进程通过独立 HTTP Session 上传 DataFrame 批次，支持位置对应、类型转换、附加字段和同 label 重试。`db_config.http_port` 默认 8030；前后 SQL 可选，使用 `db_config.port`（默认 9030）。配置与提交语义见 [StarRocks Writer](docs/starrocks-writer.md)，完整示例见 [MDB → StarRocks](examples/mdb-to-starrocks.json)。

### MDB 文件读取

`mdb_reader` 通过 ODBC 只读访问 Access `.mdb` 表，使用 fetchmany 按 chunk_size 分批输出 DataFrame，接入现有 1 读 + N 写多进程流水线。支持路径、表名、驱动、选列及可选类型转换；默认保留数据库原生类型，可在 Writer 中完成转换。

```bash
python -m pip install -e '.[mdb]'
# macOS 还需 brew install mdbtools unixodbc；Windows 需 Access ODBC 驱动。
python main.py -job examples/test_products.json \
  -p input_path=tests/data/mdb/sample20261130.mdb -p source_table=Products
```

Windows、macOS、Linux 统一使用 `"driver": "auto"`，通过 pyodbc 自动定位平台的 Access / MDBTools ODBC 驱动；Linux 支持 multiarch、lib64 等常见库路径。非标准安装可设置环境变量 `DATAXSL_MDB_DRIVER`，或在 Job 中指定驱动名/库路径。各平台仍需安装对应的系统驱动。

详见 [MDB Reader](docs/mdb-reader.md)，配置示例：[MySQL](examples/mdb-to-mysql.json)、[PostgreSQL](examples/mdb-to-postgresql.json)、[Oracle](examples/mdb-to-oracle.json)。运行前设置目标数据库环境变量并创建目标表。

### Excel 读取类型转换

`reader.parameter.column` 按配置在数据入队前转换类型，例如：

```json
"column": [
  {"index": "0", "type": "string"},
  {"index": "1", "type": "decimal"},
  {"index": "2", "type": "date", "format": "yyyyMMdd"}
]
```

index 指插入 IDX、执行 use_cols 后的输出列位置，从 0 开始；类型配置不改变列顺序。未声明类型的列保持原行为，空值保留为 None，转换失败立即报错。已有 column 配置现在会生效，不再作为旧元数据忽略。Reader 已转换的字段一般无需在 Writer 重复配置类型；Writer 的 column_types 仍可用于附加常量字段。

### REST API 读取

`restapi_reader` 支持 GET/POST JSON 数据、用户名密码登录获取 Token（支持 URL 路径模板）、可配置 Token 节点/请求头/前缀、401 刷新、按响应元数据分页和跨页 DataFrame 分批。`read_timeout` 单位为毫秒，`max_retry` 为额外重试次数，`backoff_factor` 控制指数退避。

完整说明见 [REST API Reader](docs/restapi-reader.md)，运行配置见 [REST API → MySQL](examples/restapi-to-mysql.json)。返回 `data.Authorization: "Bearer ..."` 时配置 `token_path: "data.Authorization"`、`token_prefix: ""`。仅实现读取，尚未实现 REST Writer。

### PostgreSQL 写入

安装命令会同时安装 Psycopg 3 驱动。配置示例见 [excel-to-postgresql.json](examples/excel-to-postgresql.json)，使用 `postgresql_writer`，仍为 1 个读进程 + `parallel` 个独立写进程。支持 MySQL Writer 相同的 `pre_sql`、`post_sql`、`session`、`additive_attr`、`column_types`，字段按位置对应。

```sql
-- 在测试数据库事先创建目标表。
CREATE TABLE public.etl_demo (
    account text,
    amount numeric,
    biz_date date
);
```

```bash
# 设置 PostgreSQL 的 DB_HOST / DB_USER / DB_PASSWORD / DB_NAME。
python main.py -job examples/excel-to-postgresql.json \
  -p input_path=/path/to/input.xlsx -p biz_date=2026-09-18
```

`table` 可写 `表名` 或 `schema.表名`，大小写按配置原样保留；`column` 填实际字段名，无需自行加引号。数据库名使用 `database` 或 `dbname`，不能同时配置。`connect_timeout` 默认 10 秒；SQL 执行超时通过 `session` 设置 `statement_timeout`（示例为 30 秒），不使用 MySQL 的 `read_timeout` / `write_timeout` / `charset`。目前仅支持 INSERT，尚未实现 PostgreSQL Reader。

`db_config.schema` 可选，例如 `"schema": "test"`。它为未限定的 `table` 补充 schema，并在每个连接执行 `session` 之前设置 `search_path`，因此 `pre_sql`、`post_sql` 中未限定的表也会在该 schema 中查找。示例使用 `table: "etl_demo"` 和 `schema: "public"`，目标仍为 public.etl_demo。已限定的 `table` 优先采用其自身 schema；未配置时保留连接原有的 search_path。schema 必须是非空名称，目标 schema 和表需事先存在。

`pre_sql`、`post_sql`、`session` 原样执行；显式设置 search_path 的 session SQL 可以覆盖初始配置。若真实表名和列名为大写，手写 SQL 也要加双引号，如 `DELETE FROM "test"."ETL_DEMO" WHERE "C_SOURCEDETAILS" = 'demo'`；若数据库实际名称为小写，则 table/column 配置使用小写。参见 [PostgreSQL 标识符规则](https://www.postgresql.org/docs/17/sql-syntax-lexical.html#SQL-SYNTAX-IDENTIFIERS)。

### Oracle 写入

使用独立的 `oracle_writer`，配置见 [excel-to-oracle.json](examples/excel-to-oracle.json)，详细说明见 [Oracle Writer](docs/oracle-writer.md)。安装时会引入 `oracledb>=3.4,<4`；默认 Thin 模式，无需 Oracle Client，面向 Oracle Database 12.1+。当前仅实现同步多进程 INSERT。

支持 `host + service_name`、`host + sid` 或 `dsn` 三种连接配置。`parallel` 个写进程分别建立连接，按 DataFrame 批次执行 `executemany` 并提交；支持 `pre_sql`、`post_sql`、`session`、`additive_attr`、`column_types` 和可选 `db_config.schema`。普通表名/列名按 Oracle 规则转大写，显式双引号名称保留大小写。字段按位置对应。

```bash
# 设置 DB_HOST / DB_USER / DB_PASSWORD / DB_SERVICE_NAME，预先创建目标表。
python main.py -job examples/excel-to-oracle.json \
  -p input_path=/path/to/input.xlsx -p biz_date=2026-09-28
```

## Wheel 打包与测试环境安装

```bash
python -m pip wheel --no-deps --wheel-dir dist .
python -m pip install ./dist/dataxsl-1.1.3-py3-none-any.whl
python -m dataxsl --help
python -m dataxsl -job /path/to/job.json -p bizDate=20240731 -p bizYear=2024
# 也可使用安装后生成的 dataxsl 命令，参数相同。
```

[`requirements.txt`](requirements.txt) 声明同步 CLI 和连接器的直接运行依赖，Setuptools 将其写入 wheel 元数据。安装 wheel 时，pip 会从配置的软件源解析并安装这些依赖。离线部署需为目标 Linux 架构和 Python 版本准备依赖 wheel。

请为运行环境提供业务 Job JSON、输入文件及数据库凭据。日志配置沿用当前工作目录下的 `config/logging-<APP_ENV>.yaml` 或 `config/logging.yaml`，缺省时输出 INFO 控制台日志。已有源码启动方式 `python main.py` 保留。

### Docker 与 Dagster

将 `dist/dataxsl-1.1.3-py3-none-any.whl` 复制到 Dagster `user_code` 服务的 Docker 构建上下文根目录。在该服务的 Dockerfile 中加入以下步骤。若作业由独立的运行容器执行，也需在其镜像中安装 wheel。

```dockerfile
COPY dataxsl-1.1.3-py3-none-any.whl /tmp/
RUN python -m pip install --no-cache-dir /tmp/dataxsl-1.1.3-py3-none-any.whl
```

读取 MDB 时，将安装目标改为 `'/tmp/dataxsl-1.1.3-py3-none-any.whl[mdb]'`。Debian slim 镜像还需安装 `unixodbc` 和 `odbc-mdbtools`。在执行作业的容器内挂载 Job JSON 和输入数据，并按 Job 所需注入环境变量。

在已有 Dagster 项目的 `defs` 目录中添加以下定义。`check=True` 让 CLI 的非零退出码标记 Dagster 步骤失败。

```python
import subprocess
import sys

import dagster as dg


class DataxslConfig(dg.Config):
    job_path: str
    params: dict[str, str] = {}


@dg.op
def run_dataxsl(config: DataxslConfig) -> None:
    command = [sys.executable, "-m", "dataxsl", "-job", config.job_path]
    for key, value in config.params.items():
        command.extend(["-p", f"{key}={value}"])
    try:
        subprocess.run(command, check=True)
    except subprocess.CalledProcessError as exc:
        raise dg.Failure(f"DataXSL 退出码为 {exc.returncode}，详见计算日志。") from None


@dg.job
def dataxsl_job():
    run_dataxsl()
```

在 Dagster Launchpad 或调度定义中提供运行配置。`job_path` 和输入文件路径以执行容器内的挂载位置为准，凭据通过环境变量传入。

```yaml
ops:
  run_dataxsl:
    config:
      job_path: /jobs/excel-to-mysql.json
      params:
        input_path: /data/input.xlsx
        biz_date: "2026-12-11"
```
