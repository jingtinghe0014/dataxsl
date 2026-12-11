# StarRocks Stream Load Writer

`starrocks_writer` 独立实现 Writer 接口，接入 `main.py` 的 1 读 + N 写进程模型。每个写进程创建自己的 HTTP Session，按队列中的 DataFrame 批次执行 Stream Load。支持 Python 3.12+，复用现有 Requests、PyMySQL 依赖。

## 配置

```json
{
  "name": "starrocks_writer",
  "parameter": {
    "writerMode": "insert",
    "table": "etl_demo",
    "column": ["id", "name", "amount"],
    "column_types": {"id": "int", "amount": "decimal"},
    "additive_attr": {},
    "pre_sql": [],
    "post_sql": [],
    "db_config": {
      "host": "${DB_HOST}",
      "http_port": 8030,
      "port": 9030,
      "user": "${DB_USER}",
      "password": "${DB_PASSWORD}",
      "database": "${DB_NAME}",
      "scheme": "http"
    },
    "connect_timeout": 10,
    "read_timeout": 660,
    "load_timeout": 600,
    "max_retry": 3,
    "backoff_factor": 1,
    "label_prefix": "dataxsl",
    "verify": true
  }
}
```

| 参数 | 说明 |
| --- | --- |
| db_config.host/user/password/database | 必填；host 是主机名或不带方括号的 IPv6 地址，不含协议和端口。password 支持 ENC(...) |
| db_config.http_port | Stream Load HTTP 端口，默认 8030 |
| db_config.port | 前后 SQL 使用的 MySQL 协议端口，默认 9030；没有 SQL 时不建立 SQL 连接 |
| db_config.scheme | http 或 https，默认 http |
| table / column | 目标表和按输入顺序排列的目标列；第一版支持英文字母或下划线开头、其后为字母/数字/下划线的标识符，库名在 database 配置 |
| writerMode | 仅 insert，实际重复键行为由 StarRocks 表模型决定 |
| column_types / additive_attr | 与已有 Writer 一致，按目标列声明转换；附加字段替换同名源列或追加到末尾，再按位置对应目标列 |
| pre_sql / post_sql / session | 可选字符串或字符串数组。session 仅在前后 SQL 的连接中执行，不影响 HTTP 导入 |
| connect_timeout / read_timeout | HTTP 连接、响应读取超时，单位秒，默认 10 / 660；也用于前后 SQL 连接。read_timeout 必须大于 load_timeout |
| load_timeout | 服务端单批导入超时秒数，默认 600 |
| max_retry | 失败后的额外尝试次数，默认 3，范围 0–20 |
| backoff_factor | 指数退避秒数，默认 1；依次等待 factor、2×factor、4×factor，单次最多 60 秒；支持取消 |
| label_prefix | 默认 dataxsl；字母开头，后续允许字母、数字、下划线、连字符，总长最多 40；每批自动追加 UUID |
| verify | HTTPS 证书校验，默认 true；也可填写 CA 文件路径 |

## 批次、类型与多进程

Reader 的 chunk_size（REST Reader 为 batch_size）决定每次导入行数，Writer 不再次拆批或合批。每批按输入字段位置生成以目标列名为键的 JSON 数组，设置 format=json、strip_outer_array=true 和 columns；无需配置源字段名映射。

空值转 JSON null；中文、引号、换行由 JSON 编码处理。Decimal 编码为十进制字符串以保留精度，日期/时间编码为 ISO 文本，由目标字段类型解析；布尔值保留 JSON boolean。不支持的值或转换错误直接失败，不静默丢行。类型转换在写进程执行，可通过 parallel 增加并发。

HTTP PUT 地址为 `/api/{database}/{table}/_stream_load`，使用用户名密码 Basic 认证。支持 FE 返回的 307/308 重定向，向 FE 指定的 BE/CN 保留请求体、label 和认证。只跟随相同导入路径，最多 3 次，不允许 HTTPS 降级 HTTP。应使用可信集群入口，并确保运行环境可以访问 FE 和重定向目标 BE/CN。HTTP Session 不使用环境代理或 netrc。请求流程参见 [StarRocks Stream Load 说明](https://docs.starrocks.io/docs/loading/StreamLoad/)。

## 成功、重试与提交边界

固定 strict_mode=true、max_filter_ratio=0，不开放过滤条件或宽松导入选项。HTTP 200 还需检查 JSON Status：Success 才表示数据可见；Publish Timeout 表示已提交但可见性尚待完成，记录告警并继续，不能再次提交。两者均检查总行数、导入行数等于当前批次行数，过滤和未选中行数为 0。参见 [官方返回值与参数](https://docs.starrocks.io/docs/sql-reference/sql-statements/loading_unloading/STREAM_LOAD/)。

连接错误、超时、HTTP 408/429/500/502/503/504 可以重试；同一批次始终复用同一 label 和相同 JSON 字节。重试遇到 Label Already Exists + FINISHED 确认此前请求完成，RUNNING 继续等待并重试；其他状态失败。不解析服务端 Message 来猜测成功。FINISHED 响应不提供原批次行数，按当前批次计数，依赖固定零过滤设置和仅本次重试持有的随机 label。该响应形式参考 [StarRocks 官方客户端示例](https://github.com/StarRocks/demo/blob/master/MiscDemo/stream_load/java/StarRocksStreamLoad.java)。

重试耗尽或响应损坏可能意味着提交结果不确定；异常包含 label 便于查服务端记录。不会自动换 label 重传。此机制只覆盖一次作业中某批次的重试，不提供整作业重跑去重；重新执行作业会产生新 label。

发生重试时输出 WARNING，包含尝试次数、等待秒数、失败类型（如 ConnectionError / ConnectTimeout / ReadTimeout / HTTP 503）、初始或重定向目标的主机与端口、label。耗尽时 `last_error` 保留最后原因；RUNNING 状态也单独标明。不会记录原始异常正文、URL 查询参数或响应体。看到 ConnectionError 应先检查端口映射和目标连通性，而不是直接增加重试次数。

主流程仍为 validate → pre_deal → process_data → post_deal → invoke_hook。前后 SQL 独立连接、autocommit 执行，各 Stream Load 批次独立提交。失败不回滚已提交批次或已执行的 pre_sql。Publish Timeout 后的 post_sql 不能依赖该批数据已立即可见。并行写入不保证批次全局顺序，目标表的键模型决定重复键的最终行为。

错误和日志不输出密码、请求体、服务端 Message 或 ErrorURL。只实现写入，不含 StarRocks Reader、自动建表、跨批事务、部分更新或 Merge Commit。

## 完整示例

### HTTP 401 / 403 排查

SQL 登录或 pre_sql 成功不代表具备导入权限。Stream Load 需要目标表的 INSERT 权限，参见 [StarRocks 导入权限说明](https://docs.starrocks.io/docs/loading/loading_introduction/loading_concepts/)。遇到 401 / 403，错误会标明是初始入口还是重定向目标返回，并提示检查凭据及 INSERT 权限；不输出原始响应体。

先用作业账号运行 `SHOW GRANTS`。若缺少 INSERT，由有授权权限的管理员按目标表授权，例如：

```sql
GRANT INSERT ON TABLE ods.etl_mdb_products TO USER 'datadealer'@'%';
```

已有 DELETE、SELECT 或数据库级 DDL 权限不能代替 INSERT。若授权完整，继续核对 HTTP 端口是否对应同一集群、HTTP 凭据和代理/重定向目标的认证要求。401 / 403 不自动重试。

### 运行示例

Docker 环境中 `http_port` 应填写宿主机实际开放的 Stream Load 入口端口。部分 all-in-one 镜像通过 8080 提供代理入口；此时配置 8080，而不是沿用默认 8030。以 `docker ps` 的端口映射和容器服务配置为准。如果直接连接 FE，还需保证宿主机能访问 FE 返回的 BE/CN 重定向地址。SQL 9030 可登录并不能证明 HTTP 导入入口连通。

见 [MDB → StarRocks](../examples/mdb-to-starrocks.json)。可替换 Reader 为现有 Excel / REST API Reader，并按位置调整 column。

先在测试库创建目标表（以下单副本适用于单节点测试环境）：

```sql
CREATE TABLE etl_mdb_products (
    product_id BIGINT,
    product_code VARCHAR(100),
    product_name VARCHAR(255),
    list_price DECIMAL(19,4),
    is_active BOOLEAN
)
DUPLICATE KEY(product_id)
DISTRIBUTED BY HASH(product_id) BUCKETS 4
PROPERTIES ("replication_num" = "1");
```

```bash
# 先设置 DB_HOST / DB_USER / DB_PASSWORD / DB_NAME
python main.py -job examples/mdb-to-starrocks.json \
  -p input_path=tests/data/mdb/sample20261130.mdb -p source_table=Products
```

## 验证

2026-12-10：18 项 StarRocks 测试通过，新增网络错误类型、重定向目标地址、临时 HTTP 状态、重试次数及脱敏日志验证。本机排查确认 all-in-one 容器的宿主机入口为 8080，8030 未映射；仅做只读连接检查，未重跑带 pre_sql 的业务作业。

```bash
PYTHONPATH=src python -B -m unittest discover -s tests/unit -p test_starrocks.py -v
```

2026-12-04：15 项测试通过。测试使用模拟 SQL 和本地 HTTP 服务，覆盖配置、位置和类型、认证重定向、同 label 重试、返回状态与行数、资源清理，以及真实 spawn 1 读 + 3 写进程的成功/失败流程。未连接真实 StarRocks 集群，版本兼容性和吞吐需在测试环境验证。
