"""
示例入口脚本。

用于演示如何初始化数据库结构，并展示如何调用基于 zip 的分时数据导入管道。
"""

from pathlib import Path

from moneydog_db.db import init_schema
from moneydog_db.logging_utils import setup_logging
from moneydog_db.pipelines.zip_minute_bars import (
    Index1MinZipPipeline,
    Stock1MinZipPipeline,
    _run_streaming_pipeline,
)


LOGGER = setup_logging(__name__)


def init_db() -> None:
    """
    初始化 DuckDB 基础表结构。

    该函数仅负责建表，不做数据导入。
    """
    LOGGER.info("Initializing DuckDB schema...")
    init_schema()
    LOGGER.info("Schema initialization completed.")


def import_from_zip_demo() -> None:
    """
    示例：从指定 zip 目录导入 1 分钟指数与个股分时数据。

    注意：
    - 默认使用用户桌面的测试数据路径；
    - 实际使用时可根据需要调整目录路径和年份范围。
    """
    index_zip_dir = Path("/Users/xgw/Desktop/指数测试")
    stock_zip_dir = Path("/Users/xgw/Desktop/个股测试")

    index_pipeline = Index1MinZipPipeline(zip_dir=index_zip_dir)
    stock_pipeline = Stock1MinZipPipeline(zip_dir=stock_zip_dir)

    LOGGER.info("Importing index 1-min data from %s", index_zip_dir)
    _run_streaming_pipeline(index_pipeline, source="index_1m_zip", zip_dir=index_zip_dir)

    LOGGER.info("Importing stock 1-min data from %s", stock_zip_dir)
    _run_streaming_pipeline(stock_pipeline, source="stock_1m_zip", zip_dir=stock_zip_dir)


def main() -> None:
    """
    项目入口函数。

    当前示例执行两步：
    1. 初始化 DuckDB 表结构；
    2. 从压缩分时数据导入 1 分钟指数与个股行情。
    """
    init_db()
    import_from_zip_demo()


if __name__ == "__main__":
    main()

