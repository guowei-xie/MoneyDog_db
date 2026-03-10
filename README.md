## MoneyDog_db

### 项目简介

`MoneyDog_db` 用于**清洗/归一化本地行情数据**并写入 **DuckDB**，形成可查询的统一表结构，方便后续量化研究与数据对齐。

目前支持：

- **日线 CSV 导入**（个股前复权、指数日线）
- **1 分钟分时 CSV 导入**（个股、指数）
- **交易日历构建**（从上证指数日线提取交易日写入 `trade_calendar`）
- **数据库概览工具**（快速查看各表行数与时间范围）

---

### 环境与安装

- **Python**：建议 3.10+
- **依赖**：见 `requirements.txt`（当前仅 `duckdb`、`pandas`）

安装步骤（macOS）：

```bash
python3 -m venv .venv
source .venv/bin/activate
pip install -r requirements.txt
```

---

### 配置说明（`config.ini`）

项目默认读取仓库根目录的 `config.ini`（不存在则使用默认值）。路径同时支持**相对项目根目录**与**绝对路径**。

关键配置项：

- **`[db].path`**：DuckDB 数据库文件路径（默认 `data/moneydog.duckdb`）
- **`[paths].stock_daily_dir`**：个股日线 CSV 目录（例如 `daily_qfq/*.csv`）
- **`[paths].index_daily_dir`**：指数日线 CSV 目录（例如 `指数_日_kline/*.csv`）
- **`[paths].index_minute_dir` / `[paths].stock_minute_dir`**：1 分钟分时 CSV 数据目录（可选；支持子目录）
- **`[logging].level`**：日志级别（DEBUG/INFO/WARNING/ERROR）
- **`[logging].file`**：可选日志文件（建议 `logs/moneydog.log`；`logs/` 在 `.gitignore` 中忽略）

示例（可按你的机器路径调整）：

```ini
[db]
path = data/moneydog.duckdb

[paths]
stock_daily_dir = /Users/xxx/data/daily_qfq
index_daily_dir = /Users/xxx/data/index_daily
index_minute_dir =
stock_minute_dir =

[logging]
level = INFO
file = logs/moneydog.log
```

---

### 快速开始

#### 1) 初始化数据库表结构

入口脚本会先执行建表（见 `moneydog_db/db.py:init_schema`），包含：

- `stock_1day_bars`
- `index_1day_bars`
- `stock_1m_bars`
- `index_1m_bars`
- `trade_calendar`

执行：

```bash
python main.py
```

说明：`main.py` 会按顺序尝试以下流程（均由 `config.ini` 控制路径，未配置/路径不存在会自动跳过并打日志）：

- 导入 1 分钟分时 CSV（个股/指数）
- 导入日线 CSV（个股/指数）
- 基于上证指数日线构建/补齐交易日历

#### 2) 导入日线 CSV（个股/指数）

日线导入读取 `config.ini` 中的 `stock_daily_dir` / `index_daily_dir`，实现位于：

- 日线导入：`moneydog_db/pipelines/csv_daily_bars.py`
- 交易日历：`moneydog_db/pipelines/trade_calendar.py:build_trade_calendar_from_sse_index`

如果目录未配置或不存在，会跳过并在日志中提示。

#### 3) （可选）导入 1 分钟分时 CSV

`main.py` 中包含导入函数 `import_minute_from_csv()`，会读取：

- `paths.index_minute_dir`：指数分时 CSV 目录（匹配 `*.csv`，默认递归子目录）
- `paths.stock_minute_dir`：个股分时 CSV 目录（匹配 `*.csv`，默认递归子目录）

同样地，目录未配置或不存在会跳过并在日志中提示。

#### 4) 断点续传（断电/中断后接续导入）

分时与日线导入都内置了“**按文件粒度的断点续传**”机制，适合长时间跑批场景：

- **进度记录表**：`ingestion_checkpoint`（与行情表同在 DuckDB 中）
- **记录维度**：`pipeline` + `source`
  - `pipeline`：对应管道目标表名，例如 `stock_1day_bars`、`index_1m_bars`
  - `source`：调用方传入的来源标识，例如 `stock_1d_csv`、`index_1m_csv`
- **记录内容**：`completed_files` = 已成功处理完成的 CSV 文件数量
- **落库点**：每次批量写入数据库时，同一事务内更新进度（数据与进度保持一致）

入口函数中使用的两个流式导入 API：

- 日线导入：`moneydog_db/pipelines/csv_daily_bars.py:run_streaming_csv_pipeline`
- 分时导入：`moneydog_db/pipelines/csv_minute_bars.py:run_streaming_minute_csv_pipeline`

它们均有一个参数 `resume: bool = True`，默认开启断点续传：

- 当脚本中断后再次运行时，会自动读取 `ingestion_checkpoint`；
- 按 `completed_files` **跳过对应数量的 CSV 文件**，从上次成功处理的文件之后继续导入。

如果需要强制从头重跑某个任务，可以：

- 在你自己的调用中将 `resume=False`，本次导入不使用历史进度；
- 或在 DuckDB 里手动清理对应进度记录，例如：

```sql
DELETE FROM ingestion_checkpoint
WHERE pipeline = 'stock_1m_bars' AND source = 'stock_1m_csv';
```

---

### 数据表与字段约定

项目将不同来源的数据清洗为统一 schema（便于下游查询）：

- **K 线表**：`*_bars`（日线/分时均一致）
  - `code`：证券代码（个股一般归一化为 `600000.SH` / `000001.SZ` 等）
  - `name`：名称（部分数据源可能为空）
  - `timestamp`：Unix epoch 秒（BIGINT）
  - `timeformat`：时间戳（TIMESTAMP）
  - `open/high/low/close`：价格（DOUBLE）
  - `volume`：成交量（DOUBLE；指数分时数据可能缺失，当前置 0 占位）
  - `amount`：成交额（DOUBLE）

- **交易日历表**：`trade_calendar`
  - `trade_date`：交易日（DATE）
  - `timestamp`：Unix epoch 秒（BIGINT）
  - `timeformat`：时间戳（TIMESTAMP）

幂等策略（避免重复数据）：

- **日线 CSV**：按 `(code, timestamp)` 先删后插覆盖（见 `csv_daily_bars.py:_delete_then_insert_by_code_timestamp`）
- **交易日历**：默认仅补齐新增交易日；可 `replace_existing=True` 全量重建

---

### 查看数据库概览

`moneydog_db/db_overview.py` 可展示当前数据库所有表的行数、时间范围，并对每个表打印最近时刻的 5 行示例。

运行方式：

```bash
python moneydog_db/db_overview.py
```

---

### 目录结构（核心）

- `main.py`：示例入口（建表、导入日线、可选导入分时）
- `config.ini`：运行配置（路径、日志、DB 文件）
- `moneydog_db/config.py`：配置加载（带缓存）
- `moneydog_db/logging_utils.py`：日志初始化（控制台 + 可选文件）
- `moneydog_db/db.py`：DuckDB 连接与建表
- `moneydog_db/db_overview.py`：数据库概览工具
- `moneydog_db/pipelines/`
  - `base.py`：导入管道基类
  - `csv_daily_bars.py`：日线 CSV 导入（个股/指数）
  - `csv_minute_bars.py`：1 分钟分时 CSV 导入（个股/指数）
  - `trade_calendar.py`：交易日历构建

---

### 日志管理建议

项目统一通过 `moneydog_db/logging_utils.py:setup_logging()` 初始化日志：

- **开发调试**：将 `config.ini` 的 `logging.level` 设为 `DEBUG`
- **长期运行**：配置 `logging.file = logs/moneydog.log`，并按需使用系统侧 logrotate/定期归档（项目内默认只负责写入，不做轮转）

`.gitignore` 已忽略 `logs/` 与常见数据库文件（`*.duckdb` 等），适合本地落库与落日志。

