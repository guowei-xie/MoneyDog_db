"""
示例入口脚本。

用于演示如何初始化数据库结构，并展示如何调用基于本地 CSV 的分时/日线数据导入管道。
"""

from moneydog_db.db import init_schema
from moneydog_db.config import load_settings
from moneydog_db.logging_utils import setup_logging
from moneydog_db.pipelines.csv_minute_bars import (
    Index1MinCsvPipeline,
    Stock1MinCsvPipeline,
    run_streaming_minute_csv_pipeline,
)
from moneydog_db.pipelines.csv_daily_bars import (
    Index1DayCsvPipeline,
    Stock1DayCsvPipeline,
    run_streaming_csv_pipeline,
)
from moneydog_db.pipelines.trade_calendar import build_trade_calendar_from_sse_index


LOGGER = setup_logging(__name__)


def init_db() -> None:
    """
    初始化 DuckDB 基础表结构。

    该函数仅负责建表，不做数据导入。
    """
    LOGGER.info("Initializing DuckDB schema...")
    init_schema()
    LOGGER.info("Schema initialization completed.")


def import_minute_from_csv() -> None:
    """
    从本地 CSV 目录导入 1 分钟指数与个股分时数据。

    注意：
    - 分时 CSV 目录从项目根目录 `config.ini` 读取；
    - 若未配置目录或目录不存在，将跳过导入并给出提示日志。
    """
    settings = load_settings()
    index_minute_dir = settings.index_minute_dir
    stock_minute_dir = settings.stock_minute_dir

    if index_minute_dir is None or stock_minute_dir is None:
        LOGGER.warning(
            "未在 config.ini 配置分时 csv 目录（paths.index_minute_dir / paths.stock_minute_dir），已跳过分时导入。"
        )
        return

    if not index_minute_dir.exists() or not stock_minute_dir.exists():
        LOGGER.warning(
            "分时 csv 目录不存在，已跳过分时导入。index=%s stock=%s",
            index_minute_dir,
            stock_minute_dir,
        )
        return

    index_pipeline = Index1MinCsvPipeline(csv_dir=index_minute_dir)
    stock_pipeline = Stock1MinCsvPipeline(csv_dir=stock_minute_dir)

    LOGGER.info("Importing index 1-min data from %s", index_minute_dir)
    run_streaming_minute_csv_pipeline(
        index_pipeline,
        source="index_1m_csv",
        csv_dir=index_minute_dir,
    )

    LOGGER.info("Importing stock 1-min data from %s", stock_minute_dir)
    run_streaming_minute_csv_pipeline(
        stock_pipeline,
        source="stock_1m_csv",
        csv_dir=stock_minute_dir,
    )


def import_daily_from_csv() -> None:
    """
    从本地 CSV 目录导入日线数据（个股/指数）。

    目录从项目根目录 `config.ini` 读取：
    - paths.stock_daily_dir：个股前复权日线 CSV 目录（例如：`daily_qfq/*.csv`）
    - paths.index_daily_dir：指数日线 CSV 目录（例如：`指数_日_kline/*.csv`）

    若未配置目录或目录不存在，将跳过导入并给出提示日志。
    """
    settings = load_settings()
    stock_daily_dir = settings.stock_daily_dir
    index_daily_dir = settings.index_daily_dir

    if stock_daily_dir is None or index_daily_dir is None:
        LOGGER.warning(
            "未在 config.ini 配置日线 csv 目录（paths.stock_daily_dir / paths.index_daily_dir），已跳过日线导入。"
        )
        return

    if not stock_daily_dir.exists() or not index_daily_dir.exists():
        LOGGER.warning(
            "日线 csv 目录不存在，已跳过日线导入。stock=%s index=%s",
            stock_daily_dir,
            index_daily_dir,
        )
        return

    stock_pipeline = Stock1DayCsvPipeline(csv_dir=stock_daily_dir)
    index_pipeline = Index1DayCsvPipeline(csv_dir=index_daily_dir)

    LOGGER.info("Importing stock 1-day data from %s", stock_daily_dir)
    run_streaming_csv_pipeline(stock_pipeline, source="stock_1d_csv", csv_dir=stock_daily_dir)

    LOGGER.info("Importing index 1-day data from %s", index_daily_dir)
    run_streaming_csv_pipeline(index_pipeline, source="index_1d_csv", csv_dir=index_daily_dir)

    # 基于上证指数日线更新交易日历
    build_trade_calendar_from_sse_index()


def main() -> None:
    """
    项目入口函数。

    当前默认执行两步：
    1. 初始化 DuckDB 表结构；
    2. 从本地 CSV 目录导入分时与日线数据（个股/指数）。

    分时与日线目录均由 `config.ini` 控制；未配置/目录不存在会自动跳过并打日志。
    """
    init_db()
    import_minute_from_csv()
    import_daily_from_csv()


if __name__ == "__main__":
    main()

