"""
交易日历表构建管道。

该管道从 `index_1day_bars`（指数日线）中提取“上证指数”的交易日期，
去重并按日期排序后写入 `trade_calendar` 表，用于后续对齐/补齐等工作。
"""

from __future__ import annotations

from dataclasses import dataclass
from typing import Optional, Sequence

import pandas as pd

from ..db import get_connection
from ..logging_utils import setup_logging


LOGGER = setup_logging(__name__)


@dataclass(frozen=True)
class TradeCalendarBuildResult:
    """
    交易日历构建结果。

    :param used_filter: 实际使用的过滤条件描述（例如 "code=000001" 或 "all_index_1day_bars"）。
    :param selected_dates: 从源表筛选得到的日期数量（去重后）。
    :param inserted_dates: 实际写入到 trade_calendar 的日期数量（幂等后，可能小于 selected_dates）。
    :param min_date: 本次筛选到的最小交易日（字符串）；无数据时为 "-"。
    :param max_date: 本次筛选到的最大交易日（字符串）；无数据时为 "-"。
    """

    used_filter: str
    selected_dates: int
    inserted_dates: int
    min_date: str
    max_date: str


def _unique_keep_order(values: Sequence[str]) -> list[str]:
    """
    对字符串序列按出现顺序去重。

    :param values: 输入序列。
    :return: 去重后的列表。
    """
    seen: set[str] = set()
    out: list[str] = []
    for v in values:
        if v in seen:
            continue
        seen.add(v)
        out.append(v)
    return out


def _resolve_sse_index_filter(
    conn: object,
    *,
    index_code: str,
    index_name: str,
) -> tuple[str, list[object], str]:
    """
    在 `index_1day_bars` 中解析可用的“上证指数”过滤条件。

    优先级：
    - 先按 code 精确匹配（会尝试一些常见变体，例如 `000001` / `000001.SH`）；
    - 再按 name 精确匹配；
    - 最后无法命中时，退化为不加过滤（全表构建），并输出告警日志。

    :param conn: DuckDB 连接对象。
    :param index_code: 上证指数代码（默认常用为 "000001"；不同数据源可能为 "000001.SH"）。
    :param index_name: 上证指数名称（默认 "上证指数"）。
    :return: (where_sql, params, used_filter_desc)
    """
    raw_code = str(index_code or "").strip()
    raw_name = str(index_name or "").strip()

    code_candidates: list[str] = []
    if raw_code:
        code_candidates.extend([raw_code])
        if "." in raw_code:
            code_candidates.append(raw_code.split(".", 1)[0])
        else:
            code_candidates.append(f"{raw_code}.SH")
    code_candidates = _unique_keep_order([c for c in code_candidates if c])

    for c in code_candidates:
        try:
            cnt = int(
                conn.execute(
                    "SELECT COUNT(*) FROM index_1day_bars WHERE code = ?",
                    [c],
                ).fetchone()[0]
            )
        except Exception:
            cnt = 0
        if cnt > 0:
            return "code = ?", [c], f"code={c}"

    if raw_name:
        try:
            cnt = int(
                conn.execute(
                    "SELECT COUNT(*) FROM index_1day_bars WHERE name = ?",
                    [raw_name],
                ).fetchone()[0]
            )
        except Exception:
            cnt = 0
        if cnt > 0:
            return "name = ?", [raw_name], f"name={raw_name}"

    LOGGER.warning(
        "未在 index_1day_bars 中命中上证指数过滤条件（code=%s name=%s），将退化为全表构建 trade_calendar。",
        raw_code,
        raw_name,
    )
    return "1=1", [], "all_index_1day_bars"


def init_trade_calendar_table(db_path: Optional[object] = None) -> None:
    """
    初始化交易日历表（如不存在则创建）。

    注意：
    - 本项目统一在 `moneydog_db.db.init_schema` 做基础建表；
    - 这里提供独立方法，便于单独执行交易日历构建而无需依赖外部入口。

    :param db_path: 可选 DuckDB 路径（透传给 get_connection）；为空时使用配置默认路径。
    """
    with get_connection(db_path) as conn:
        conn.execute(
            """
            CREATE TABLE IF NOT EXISTS trade_calendar (
                trade_date DATE,
                timestamp  BIGINT,
                timeformat TIMESTAMP
            );
            """
        )
        try:
            conn.execute(
                "CREATE UNIQUE INDEX IF NOT EXISTS uq_trade_calendar_trade_date ON trade_calendar(trade_date);"
            )
            conn.execute(
                "CREATE INDEX IF NOT EXISTS idx_trade_calendar_timeformat ON trade_calendar(timeformat);"
            )
        except Exception:
            LOGGER.debug("Failed to create trade_calendar indexes (ignored).", exc_info=True)


def build_trade_calendar_from_sse_index(
    *,
    index_code: str = "000001",
    index_name: str = "上证指数",
    db_path: Optional[object] = None,
    replace_existing: bool = False,
) -> TradeCalendarBuildResult:
    """
    从指数日线表提取“上证指数”的交易日，去重排序后写入 `trade_calendar`。

    幂等策略：
    - 默认仅补充新增日期（不会重复插入）；
    - 当 replace_existing=True 时会先清空 trade_calendar 再全量重建。

    :param index_code: 上证指数代码（默认 "000001"）。
    :param index_name: 上证指数名称（默认 "上证指数"）。
    :param db_path: 可选 DuckDB 路径；为空时使用配置默认路径。
    :param replace_existing: 是否重建（True=先清空再重建）。
    :return: TradeCalendarBuildResult。
    """
    init_trade_calendar_table(db_path=db_path)

    with get_connection(db_path) as conn:
        where_sql, params, used_filter = _resolve_sse_index_filter(
            conn, index_code=index_code, index_name=index_name
        )

        try:
            rows = conn.execute(
                f"""
                SELECT DISTINCT CAST(timeformat AS DATE) AS trade_date
                FROM index_1day_bars
                WHERE {where_sql}
                  AND timeformat IS NOT NULL
                ORDER BY trade_date
                """,
                params,
            ).fetchall()
        except Exception:
            LOGGER.exception("读取 index_1day_bars 失败，无法构建 trade_calendar。")
            raise

        if not rows:
            LOGGER.warning(
                "未从 index_1day_bars 筛选到任何日期（filter=%s）。请先导入指数日线数据。",
                used_filter,
            )
            return TradeCalendarBuildResult(
                used_filter=used_filter,
                selected_dates=0,
                inserted_dates=0,
                min_date="-",
                max_date="-",
            )

        trade_dates = pd.Series(pd.to_datetime([r[0] for r in rows], errors="coerce")).dropna()
        trade_dates = trade_dates.dt.normalize().sort_values()

        df = pd.DataFrame(
            {
                "trade_date": trade_dates.dt.date.astype("object"),
                "timeformat": trade_dates.astype("datetime64[ns]"),
            }
        )
        df["timestamp"] = (df["timeformat"].astype("int64") // 10**9).astype("int64")
        df = df[["trade_date", "timestamp", "timeformat"]]

        selected_cnt = int(len(df))
        min_date = str(df["trade_date"].min()) if selected_cnt else "-"
        max_date = str(df["trade_date"].max()) if selected_cnt else "-"

        if replace_existing:
            LOGGER.info("replace_existing=True，正在清空 trade_calendar 后重建。")
            conn.execute("DELETE FROM trade_calendar")

        inserted_cnt = 0
        try:
            existing = conn.execute("SELECT trade_date FROM trade_calendar").fetchall()
            existing_set = {r[0] for r in existing}
            to_insert = df[~df["trade_date"].isin(existing_set)].copy()
            inserted_cnt = int(len(to_insert))
            if inserted_cnt == 0:
                LOGGER.info(
                    "trade_calendar 已是最新状态（filter=%s，selected=%d）。",
                    used_filter,
                    selected_cnt,
                )
                return TradeCalendarBuildResult(
                    used_filter=used_filter,
                    selected_dates=selected_cnt,
                    inserted_dates=0,
                    min_date=min_date,
                    max_date=max_date,
                )

            conn.register("tmp_calendar_df", to_insert)
            # 幂等覆盖：先删后插（即使 unique index 未生效，也能避免重复）
            conn.execute(
                """
                DELETE FROM trade_calendar
                USING tmp_calendar_df
                WHERE trade_calendar.trade_date = tmp_calendar_df.trade_date
                """
            )
            conn.execute(
                """
                INSERT INTO trade_calendar (trade_date, timestamp, timeformat)
                SELECT trade_date, timestamp, timeformat
                FROM tmp_calendar_df
                """
            )
        finally:
            try:
                conn.unregister("tmp_calendar_df")
            except Exception:
                pass

        LOGGER.info(
            "trade_calendar 构建完成：filter=%s selected=%d inserted=%d range=[%s, %s]",
            used_filter,
            selected_cnt,
            inserted_cnt,
            min_date,
            max_date,
        )
        return TradeCalendarBuildResult(
            used_filter=used_filter,
            selected_dates=selected_cnt,
            inserted_dates=inserted_cnt,
            min_date=min_date,
            max_date=max_date,
        )

