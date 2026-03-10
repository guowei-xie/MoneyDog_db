"""
导入流水线状态管理模块。

用于为 CSV/分时导入提供“断点续传”能力：
- 在 DuckDB 内维护一个轻量的进度表；
- 记录每个 (pipeline, source) 已成功处理完成的文件数量；
- 下次运行时从上次进度之后的文件继续导入。
"""

from __future__ import annotations

from dataclasses import dataclass
from typing import Optional

import duckdb

from .logging_utils import setup_logging


LOGGER = setup_logging(__name__)


@dataclass(frozen=True)
class IngestionCheckpoint:
    """
    导入进度快照。

    :param pipeline: 管道对应的目标表名（例如 `stock_1day_bars`）。
    :param source:   数据源标识字符串（例如 `stock_1d_csv`）。
    :param completed_files: 已成功处理完毕的文件数量。
    """

    pipeline: str
    source: str
    completed_files: int


def ensure_checkpoint_table(conn: duckdb.DuckDBPyConnection) -> None:
    """
    确保导入进度表存在。

    表结构：
    - pipeline: VARCHAR
    - source:   VARCHAR
    - completed_files: BIGINT
    - updated_at: TIMESTAMP
    """
    conn.execute(
        """
        CREATE TABLE IF NOT EXISTS ingestion_checkpoint (
            pipeline        VARCHAR,
            source          VARCHAR,
            completed_files BIGINT,
            updated_at      TIMESTAMP
        );
        """
    )
    # 早期版本中曾尝试创建 UNIQUE INDEX，可能会在已有重复数据时导致约束错误；
    # 这里统一清理该索引（如果存在），并不再强制唯一约束，读取时按 updated_at 取最新一条。
    try:
        conn.execute(
            "DROP INDEX IF EXISTS uq_ingestion_checkpoint_pipeline_source;"
        )
    except Exception:
        LOGGER.debug("Failed to drop old ingestion_checkpoint index (ignored).", exc_info=True)


def load_checkpoint(
    conn: duckdb.DuckDBPyConnection,
    pipeline: str,
    source: str,
) -> Optional[IngestionCheckpoint]:
    """
    读取指定 (pipeline, source) 对应的导入进度。

    :param conn: DuckDB 连接。
    :param pipeline: 管道对应的目标表名。
    :param source: 数据源标识字符串。
    :return: 若存在进度记录则返回 IngestionCheckpoint，否则返回 None。
    """
    result = conn.execute(
        """
        SELECT pipeline, source, completed_files
        FROM ingestion_checkpoint
        WHERE pipeline = ? AND source = ?
        ORDER BY updated_at DESC
        LIMIT 1
        """,
        [pipeline, source],
    ).fetchone()

    if result is None:
        return None

    return IngestionCheckpoint(
        pipeline=str(result[0]),
        source=str(result[1]),
        completed_files=int(result[2]),
    )


def save_checkpoint(
    conn: duckdb.DuckDBPyConnection,
    pipeline: str,
    source: str,
    completed_files: int,
) -> None:
    """
    保存或更新导入进度（幂等覆盖）。

    :param conn: DuckDB 连接。
    :param pipeline: 管道对应的目标表名。
    :param source: 数据源标识字符串。
    :param completed_files: 已成功处理完成的文件数量。
    """
    conn.execute(
        """
        DELETE FROM ingestion_checkpoint
        WHERE pipeline = ? AND source = ?
        """,
        [pipeline, source],
    )
    conn.execute(
        """
        INSERT INTO ingestion_checkpoint (pipeline, source, completed_files, updated_at)
        VALUES (?, ?, ?, NOW());
        """,
        [pipeline, source, int(completed_files)],
    )

