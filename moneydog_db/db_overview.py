"""
数据库数据概览脚本。

该模块可单独运行，用于展示当前 DuckDB 数据库中所有表的基础数据情况，
帮助使用者快速了解每个表的行数与时间范围等信息。
"""

from __future__ import annotations

from dataclasses import dataclass
from typing import List, Tuple, Sequence, Any, Optional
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


@dataclass(frozen=True)
class TableStats:
    """
    表统计结果。

    :param table_name: 表名。
    :param row_count: 行数。
    :param code_count_approx: 代码数量（近似去重计数）；无 code 列时为 None。
    :param min_time: 最早 timeformat（字符串）。
    :param max_time: 最晚 timeformat（字符串）。
    :param max_time_value: 最晚 timeformat 的原始值，用于取样查询。
    """

    table_name: str
    row_count: int
    code_count_approx: Optional[int]
    min_time: str
    max_time: str
    max_time_value: Any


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


def _fetch_table_stats(table_name: str) -> TableStats:
    """
    获取指定表的基础统计信息。

    当前统计包括：
    - 行数；
    - 代码数量（近似去重计数，若存在 code 列）；
    - 最早时间（timeformat 列）；
    - 最晚时间（timeformat 列）。

    :param table_name: 需要统计的表名。
    :return: TableStats。
    """
    with get_connection() as conn:
        LOGGER.debug("Fetching stats for table: %s", table_name)
        def _has_column(col: str) -> bool:
            """
            判断表是否包含指定列。

            :param col: 列名。
            :return: 是否存在。
            """
            try:
                v = conn.execute(
                    """
                    SELECT COUNT(*) AS cnt
                    FROM information_schema.columns
                    WHERE table_schema = 'main'
                      AND table_name = ?
                      AND column_name = ?
                    """,
                    [table_name, col],
                ).fetchone()[0]
                return int(v) > 0
            except Exception:
                return False

        has_code = _has_column("code")
        has_timeformat = _has_column("timeformat")

        if has_code and has_timeformat:
            row = conn.execute(
                f"""
                SELECT
                    COUNT(*) AS cnt,
                    approx_count_distinct(code) AS code_cnt,
                    MIN(timeformat) AS min_t,
                    MAX(timeformat) AS max_t
                FROM "{table_name}"
                """
            ).fetchone()
            row_count = int(row[0])
            code_cnt = int(row[1]) if row[1] is not None else None
            min_v, max_v = row[2], row[3]
        elif has_timeformat:
            row = conn.execute(
                f"""
                SELECT
                    COUNT(*) AS cnt,
                    MIN(timeformat) AS min_t,
                    MAX(timeformat) AS max_t
                FROM "{table_name}"
                """
            ).fetchone()
            row_count = int(row[0])
            code_cnt = None
            min_v, max_v = row[1], row[2]
        else:
            row_count = int(conn.execute(f'SELECT COUNT(*) AS cnt FROM "{table_name}"').fetchone()[0])
            code_cnt = None
            min_v, max_v = None, None

        if row_count == 0:
            return TableStats(
                table_name=table_name,
                row_count=0,
                code_count_approx=code_cnt,
                min_time="-",
                max_time="-",
                max_time_value=None,
            )

    min_time = str(min_v) if min_v is not None else "-"
    max_time = str(max_v) if max_v is not None else "-"
    return TableStats(
        table_name=table_name,
        row_count=row_count,
        code_count_approx=code_cnt,
        min_time=min_time,
        max_time=max_time,
        max_time_value=max_v,
    )


def _fetch_table_samples(
    table_name: str,
    max_time_value: Any,
    limit: int = 5,
) -> Tuple[Sequence[str], List[Sequence[Any]]]:
    """
    获取指定表的示例记录（最近 timeformat 的若干行）。

    说明：
    - 对于行数较大的表，`ORDER BY timeformat DESC LIMIT N` 可能触发全量排序；
      因此这里改为：先取 MAX(timeformat)，再按该时刻取样，避免排序开销。

    :param table_name: 需要读取的表名。
    :param max_time_value: 表的 MAX(timeformat) 原始值（来自统计结果）。
    :param limit: 示例行数上限。
    :return: (列名列表, 示例数据行列表)。
    """
    if max_time_value is None:
        return (), []

    with get_connection() as conn:
        LOGGER.debug(
            "Fetching sample rows for table: %s, limit=%d",
            table_name,
            limit,
        )
        rel = conn.execute(
            f'SELECT * FROM "{table_name}" WHERE timeformat = ? LIMIT {limit}',
            [max_time_value],
        )
        rows: List[Sequence[Any]] = rel.fetchall()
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

    headers = ["表名", "行数", "代码数(约)", "最早时间", "最晚时间"]
    rows: List[Tuple[str, str, str, str, str]] = []
    stats_by_table: dict[str, TableStats] = {}

    for name in table_names:
        stats = _fetch_table_stats(name)
        stats_by_table[name] = stats
        code_cnt_str = str(stats.code_count_approx) if stats.code_count_approx is not None else "-"
        rows.append((name, str(stats.row_count), code_cnt_str, stats.min_time, stats.max_time))

    # 计算每一列的宽度，方便对齐输出
    col_widths = [len(h) for h in headers]
    for row in rows:
        for idx, value in enumerate(row):
            col_widths[idx] = max(col_widths[idx], len(value))

    def _format_row(values: Tuple[str, str, str, str, str]) -> str:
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
        stats = stats_by_table.get(name)
        max_time_value = stats.max_time_value if stats is not None else None
        columns, samples = _fetch_table_samples(name, max_time_value=max_time_value, limit=5)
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

        suffix = ""
        if stats is not None and stats.max_time != "-":
            suffix = f"（timeformat={stats.max_time}）"
        print(f"\n表 `{name}` 示例记录（最多 5 行）{suffix}：")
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

