"""
数据库数据概览脚本。

该模块可单独运行，用于展示当前 DuckDB 数据库中所有表的基础数据情况，
帮助使用者快速了解每个表的行数与时间范围等信息。
"""

from __future__ import annotations

from typing import List, Tuple, Sequence, Any
import sys
from pathlib import Path

# 兼容直接以脚本运行与通过包导入两种方式
if __name__ == "__main__" and __package__ is None:
    # 将项目根目录加入 sys.path，便于使用绝对导入
    project_root = Path(__file__).resolve().parents[1]
    if str(project_root) not in sys.path:
        sys.path.insert(0, str(project_root))

from moneydog_db.db import get_connection
from moneydog_db.logging_utils import setup_logging


LOGGER = setup_logging(__name__)


def _fetch_table_names() -> List[str]:
    """
    获取当前数据库中所有用户表的名称列表。

    :return: 按名称排序的表名列表。
    """
    with get_connection() as conn:
        LOGGER.debug("Fetching table names from information_schema.tables")
        rows: List[Tuple[str]] = conn.execute(
            """
            SELECT table_name
            FROM information_schema.tables
            WHERE table_schema = 'main'
            ORDER BY table_name
            """
        ).fetchall()

    return [r[0] for r in rows]


def _fetch_table_stats(table_name: str) -> Tuple[int, str, str]:
    """
    获取指定表的基础统计信息。

    当前统计包括：
    - 行数；
    - 最早时间（timeformat 列）；
    - 最晚时间（timeformat 列）。

    :param table_name: 需要统计的表名。
    :return: (行数, 最早时间字符串, 最晚时间字符串)。
    """
    with get_connection() as conn:
        LOGGER.debug("Fetching stats for table: %s", table_name)
        row_count: int = conn.execute(
            f'SELECT COUNT(*) AS cnt FROM "{table_name}"'
        ).fetchone()[0]

        if row_count == 0:
            return 0, "-", "-"

        min_max = conn.execute(
            f'SELECT MIN(timeformat), MAX(timeformat) FROM "{table_name}"'
        ).fetchone()

    min_time = str(min_max[0]) if min_max[0] is not None else "-"
    max_time = str(min_max[1]) if min_max[1] is not None else "-"
    return row_count, min_time, max_time


def _fetch_table_samples(
    table_name: str,
    limit: int = 5,
) -> Tuple[Sequence[str], List[Sequence[Any]]]:
    """
    获取指定表的示例记录（末尾若干行）。

    当前按 timeformat 降序读取若干行，用于在终端展示最近一段时间的数据样貌。

    :param table_name: 需要读取的表名。
    :param limit: 示例行数上限。
    :return: (列名列表, 示例数据行列表)。
    """
    with get_connection() as conn:
        LOGGER.debug(
            "Fetching sample rows for table: %s, limit=%d",
            table_name,
            limit,
        )
        rel = conn.execute(
            f'SELECT * FROM "{table_name}" ORDER BY timeformat DESC LIMIT {limit}'
        )
        fetched: List[Sequence[Any]] = rel.fetchall()
        # 由于按 timeformat 降序取数，这里在内存中反转，保证打印时由旧到新。
        rows: List[Sequence[Any]] = list(reversed(fetched))
        columns: Sequence[str] = tuple(col[0] for col in rel.description or [])

    return columns, rows


def show_db_overview() -> None:
    """
    以表格形式在终端打印当前数据库的表与数据概况。

    包含信息：
    - 表名；
    - 行数；
    - 最早时间；
    - 最晚时间。
    """
    LOGGER.info("Collecting database overview...")
    table_names = _fetch_table_names()

    if not table_names:
        LOGGER.warning("当前数据库中未发现任何用户表。")
        return

    headers = ["表名", "行数", "最早时间", "最晚时间"]
    rows: List[Tuple[str, str, str, str]] = []

    for name in table_names:
        count, min_time, max_time = _fetch_table_stats(name)
        rows.append((name, str(count), min_time, max_time))

    # 计算每一列的宽度，方便对齐输出
    col_widths = [len(h) for h in headers]
    for row in rows:
        for idx, value in enumerate(row):
            col_widths[idx] = max(col_widths[idx], len(value))

    def _format_row(values: Tuple[str, str, str, str]) -> str:
        return " | ".join(
            v.ljust(col_widths[i]) for i, v in enumerate(values)
        )

    separator = "-+-".join("-" * w for w in col_widths)

    print("\n当前数据库表数据概览：")
    print(_format_row(tuple(headers)))  # type: ignore[arg-type]
    print(separator)
    for row in rows:
        print(_format_row(row))

    LOGGER.info("Database overview printed successfully.")

    # 展示每个表的示例记录
    for name in table_names:
        LOGGER.info("Printing sample rows for table: %s", name)
        columns, samples = _fetch_table_samples(name, limit=5)
        if not samples:
            print(f"\n表 `{name}` 无数据示例（表为空）。")
            continue

        col_names = [str(c) for c in columns]
        sample_rows: List[Sequence[str]] = [
            [str(v) for v in row] for row in samples
        ]

        # 计算列宽
        col_widths_sample = [len(n) for n in col_names]
        for row in sample_rows:
            for idx, value in enumerate(row):
                if idx < len(col_widths_sample):
                    col_widths_sample[idx] = max(
                        col_widths_sample[idx], len(value)
                    )
                else:
                    col_widths_sample.append(len(value))

        def _format_sample_row(values: Sequence[str]) -> str:
            return " | ".join(
                v.ljust(col_widths_sample[i])
                for i, v in enumerate(values)
            )

        separator_sample = "-+-".join("-" * w for w in col_widths_sample)

        print(f"\n表 `{name}` 示例记录（最多 5 行）：")
        print(_format_sample_row(col_names))
        print(separator_sample)
        for row in sample_rows:
            print(_format_sample_row(row))


def main() -> None:
    """
    命令行入口函数。

    直接运行本脚本即可在终端展示当前数据库的表结构与数据概况。
    """
    show_db_overview()


if __name__ == "__main__":
    main()

