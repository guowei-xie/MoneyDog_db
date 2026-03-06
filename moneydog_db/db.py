"""
DuckDB 数据库访问与建表模块。

负责：
- 建立 DuckDB 连接；
- 初始化项目所需的基础表结构；
- 提供简单的执行接口。
"""

from __future__ import annotations

from contextlib import contextmanager
from pathlib import Path
from typing import Iterator, Optional

import duckdb

from .config import load_settings
from .logging_utils import setup_logging


LOGGER = setup_logging(__name__)


@contextmanager
def get_connection(db_path: Optional[Path] = None) -> Iterator[duckdb.DuckDBPyConnection]:
    """
    获取 DuckDB 连接上下文管理器。

    :param db_path: DuckDB 文件路径，默认为配置中的路径。
    :return: 连接对象的迭代器，用于 with 语句。
    """
    db_file = db_path or load_settings().duckdb_path
    db_file.parent.mkdir(parents=True, exist_ok=True)
    LOGGER.debug("Opening DuckDB connection at %s", db_file)
    conn = duckdb.connect(str(db_file))
    try:
        yield conn
    finally:
        LOGGER.debug("Closing DuckDB connection at %s", db_file)
        conn.close()


def init_schema(db_path: Optional[Path] = None) -> None:
    """
    初始化数据库基础表结构。

    目前会创建以下表（如不存在则创建）：
    - stock_1day_bars
    - index_1day_bars
    - stock_1m_bars
    - index_1m_bars
    - trade_calendar

    :param db_path: DuckDB 文件路径，默认为配置中的路径。
    """
    bars_ddl_template = """
    CREATE TABLE IF NOT EXISTS {table_name} (
        code       VARCHAR,
        name       VARCHAR,
        timestamp  BIGINT,
        timeformat TIMESTAMP,
        open       DOUBLE,
        high       DOUBLE,
        low        DOUBLE,
        close      DOUBLE,
        volume     DOUBLE,
        amount     DOUBLE
    );
    """

    table_names = [
        "stock_1day_bars",
        "index_1day_bars",
        "stock_1m_bars",
        "index_1m_bars",
    ]

    with get_connection(db_path) as conn:
        for name in table_names:
            LOGGER.info("Ensuring table exists: %s", name)
            conn.execute(bars_ddl_template.format(table_name=name))

        LOGGER.info("Ensuring table exists: trade_calendar")
        conn.execute(
            """
            CREATE TABLE IF NOT EXISTS trade_calendar (
                trade_date DATE,
                timestamp  BIGINT,
                timeformat TIMESTAMP
            );
            """
        )
        # 索引用于保证 trade_date 唯一性与提升查询效率（若 DuckDB 版本不支持，也不影响主流程）
        try:
            conn.execute(
                "CREATE UNIQUE INDEX IF NOT EXISTS uq_trade_calendar_trade_date ON trade_calendar(trade_date);"
            )
            conn.execute(
                "CREATE INDEX IF NOT EXISTS idx_trade_calendar_timeformat ON trade_calendar(timeformat);"
            )
        except Exception:
            LOGGER.debug("Failed to create trade_calendar indexes (ignored).", exc_info=True)


def execute_sql(sql: str, db_path: Optional[Path] = None) -> duckdb.DuckDBPyRelation:
    """
    执行只读 SQL 查询并返回结果关系对象。

    :param sql: 要执行的 SQL 语句。
    :param db_path: DuckDB 文件路径，默认为配置中的路径。
    :return: DuckDB 关系对象，可进一步转换为 DataFrame 等。
    """
    with get_connection(db_path) as conn:
        LOGGER.debug("Executing SQL: %s", sql)
        return conn.execute(sql)

