"""
通用数据导入管道基类。

管道负责：
- 提取原始数据（extract）；
- 清洗与标准化（clean）；
- 转换为统一结构后加载入 DuckDB（load）。

本模块只实现框架，具体清洗逻辑留待后续按数据来源平台实现。
"""

from __future__ import annotations

from abc import ABC, abstractmethod
from typing import Any, Optional

import pandas as pd

from ..db import get_connection
from ..logging_utils import setup_logging


LOGGER = setup_logging(__name__)


class BaseIngestionPipeline(ABC):
    """
    数据导入管道抽象基类。

    子类需要实现数据提取与清洗逻辑，并指定目标表名。
    """

    table_name: str

    def __init__(self, table_name: str) -> None:
        """
        初始化管道实例。

        :param table_name: DuckDB 目标表名称。
        """
        self.table_name = table_name

    @abstractmethod
    def extract(self, *args: Any, **kwargs: Any) -> Any:
        """
        提取原始数据。

        具体实现由子类根据数据源（API、本地文件等）自行定义。
        """

    @abstractmethod
    def clean(self, raw_data: Any) -> pd.DataFrame:
        """
        清洗并转换原始数据为标准 DataFrame。

        返回的 DataFrame 应至少包含以下列：
        ['code', 'name', 'timestamp', 'timeformat', 'open', 'high', 'low', 'close', 'volume', 'amount']

        具体清洗逻辑由子类按数据来源平台实现。
        """

    def load(self, df: pd.DataFrame, conn: Optional[Any] = None) -> None:
        """
        将清洗后的 DataFrame 写入 DuckDB 目标表。

        :param df: 已清洗好的行情数据 DataFrame。
        :param conn: 可选 DuckDB 连接；提供时将复用该连接以降低数据库访问频率。
        """
        if df.empty:
            LOGGER.warning("No data to load into table %s", self.table_name)
            return

        expected_cols = [
            "code",
            "name",
            "timestamp",
            "timeformat",
            "open",
            "high",
            "low",
            "close",
            "volume",
            "amount",
        ]

        missing = [c for c in expected_cols if c not in df.columns]
        if missing:
            raise ValueError(f"DataFrame 缺失必要字段: {missing}")

        LOGGER.debug("Loading %d rows into table %s", len(df), self.table_name)
        LOGGER.debug(
            "DataFrame memory usage for table %s: %s bytes",
            self.table_name,
            int(df.memory_usage(deep=True).sum()),
        )

        insert_sql = f"""
        INSERT INTO {self.table_name}
        SELECT code,
               name,
               timestamp,
               timeformat,
               open,
               high,
               low,
               close,
               volume,
               amount
        FROM tmp_df
        """

        if conn is None:
            with get_connection() as _conn:
                _conn.register("tmp_df", df)
                _conn.execute(insert_sql)
                _conn.unregister("tmp_df")
            return

        conn.register("tmp_df", df)
        conn.execute(insert_sql)
        conn.unregister("tmp_df")

    def run(self, *args: Any, **kwargs: Any) -> None:
        """
        执行完整的 ETL 流程：提取 -> 清洗 -> 加载。

        :param args: 传递给 extract 的位置参数。
        :param kwargs: 传递给 extract 的关键字参数。
        """
        LOGGER.info("Starting pipeline for table %s", self.table_name)
        raw_data = self.extract(*args, **kwargs)
        cleaned_df = self.clean(raw_data)
        with get_connection() as conn:
            self.load(cleaned_df, conn=conn)
        LOGGER.info("Finished pipeline for table %s", self.table_name)

