"""
基于本地 CSV 的 1 分钟分时行情导入管道。

数据来源（本地目录）：
- 指数分时 CSV：例如 `/Users/xgw/Desktop/指数分时/*.csv`（允许子目录）
- 个股分时 CSV：例如 `/Users/xgw/Desktop/个股分时/*.csv`（允许子目录）

说明：
- 相较于旧版 zip 数据源，仅差异在于“文件载体”从 zip 变为目录下直接存放 CSV；
- CSV 的列结构与清洗逻辑保持不变；
- 清洗后写入：
  - 指数分时 -> `index_1m_bars`
  - 个股分时 -> `stock_1m_bars`
"""

from __future__ import annotations

from dataclasses import dataclass
import logging
from pathlib import Path
from typing import Iterator, List, Tuple

import pandas as pd

from .base import BaseIngestionPipeline
from ..ingestion_state import ensure_checkpoint_table, load_checkpoint, save_checkpoint
from ..config import load_settings
from ..db import get_connection
from ..logging_utils import setup_logging


LOGGER = setup_logging(__name__)


@dataclass(frozen=True)
class CsvScanResult:
    """
    分时 CSV 扫描结果。

    :param files: 发现的 CSV 文件列表（按路径排序）。
    :param total: 文件总数。
    """

    files: List[Path]
    total: int


def _scan_minute_csv_directory(
    csv_dir: Path,
    *,
    pattern: str = "*.csv",
    recursive: bool = True,
) -> CsvScanResult:
    """
    扫描目录下的分时 CSV 文件。

    :param csv_dir: CSV 文件目录。
    :param pattern: 文件匹配模式（默认 *.csv）。
    :param recursive: 是否递归扫描子目录（默认 True）。
    :return: CsvScanResult。
    """
    p = Path(csv_dir)
    if not p.exists():
        raise FileNotFoundError(f"CSV 目录不存在: {p}")

    files = sorted(p.rglob(pattern) if recursive else p.glob(pattern))
    LOGGER.info(
        "在目录 %s 下发现 %d 个分时 csv 文件（pattern=%s recursive=%s）",
        p,
        len(files),
        pattern,
        recursive,
    )
    return CsvScanResult(files=files, total=len(files))


def _read_minute_csv(
    path: Path,
    *,
    usecols: List[str],
    dtype: dict[str, str],
    parse_dates: List[str],
) -> pd.DataFrame:
    """
    读取单个分时 CSV，支持常见中文编码的自动回退。

    说明：
    - 不同数据源的 CSV 可能为 UTF-8 或 GBK/GB18030；
    - 若编码不匹配，列名会解码错误，导致 usecols 无法匹配而报错；
    - 因此这里按顺序尝试：UTF-8 -> GB18030。

    :param path: CSV 文件路径。
    :param usecols: 读取列白名单（按列名匹配）。
    :param dtype: pandas read_csv dtype 映射。
    :param parse_dates: 需要解析为日期的列名列表。
    :return: DataFrame。
    """
    last_err: Exception | None = None
    # 优先尝试 utf-8-sig，以自动去除 BOM（部分文件首列为“\ufeff时间”）
    for enc in ("utf-8-sig", "utf-8", "gb18030"):
        try:
            return pd.read_csv(
                path,
                usecols=usecols,
                parse_dates=parse_dates,
                dtype=dtype,
                encoding=enc,
                encoding_errors="strict",
            )
        except (UnicodeDecodeError, ValueError) as e:
            last_err = e
            LOGGER.debug("Failed to read minute csv with encoding=%s: %s", enc, path)
            continue
    assert last_err is not None
    raise last_err


def _normalize_stock_code_series(code_series: pd.Series) -> pd.Series:
    """
    向量化归一化个股代码为“数字+.+大写市场简称”的标准格式。

    支持：
    - 'sh600000' -> '600000.SH'
    - 'sz000001' -> '000001.SZ'
    - '600000.SH' / '000001.sz' -> 归一化为大写后返回

    :param code_series: 原始代码列（Series）。
    :return: 归一化后的代码列（Series）。
    """
    s = code_series.astype("string").str.strip()

    existing = s.str.extract(r"^(?P<digits>\d{6})\.(?P<market>[A-Za-z]{2})$", expand=True)
    prefix = s.str.extract(r"^(?P<market>[A-Za-z]{2})(?P<digits>\d{6})$", expand=True)

    out = s
    mask_existing = existing["digits"].notna()
    if mask_existing.any():
        out = out.where(
            ~mask_existing,
            existing["digits"] + "." + existing["market"].str.upper(),
        )

    mask_prefix = (~mask_existing) & prefix["digits"].notna()
    if mask_prefix.any():
        out = out.where(
            ~mask_prefix,
            prefix["digits"] + "." + prefix["market"].str.upper(),
        )

    unexpected = (~mask_existing) & (~mask_prefix) & out.notna() & (out != "")
    unexpected_cnt = int(unexpected.sum())
    if unexpected_cnt:
        LOGGER.debug("Unexpected minute stock code formats: %d", unexpected_cnt)

    return out.fillna("").astype(str)


def _datetime64_to_epoch_seconds(dt_series: pd.Series) -> pd.Series:
    """
    将 datetime64[ns] 序列转换为 Unix epoch 秒（int64）。

    :param dt_series: datetime64[ns] 序列。
    :return: epoch 秒序列（int64）。
    """
    return (dt_series.astype("int64") // 10**9).astype("int64")


class Index1MinCsvPipeline(BaseIngestionPipeline):
    """
    指数 1 分钟分时 CSV 导入管道。
    """

    def __init__(self, csv_dir: Path) -> None:
        """
        初始化指数分时导入管道。

        :param csv_dir: 指数分时 CSV 所在目录。
        """
        super().__init__(table_name="index_1m_bars")
        self.csv_dir = Path(csv_dir)

    def extract(self, csv_files: List[Path] | None = None) -> Iterator[Tuple[str, pd.DataFrame]]:
        """
        以流式方式逐个读取指数分时 CSV 文件。

        :param csv_files: 预先扫描得到的 CSV 列表；为 None 时内部扫描 `self.csv_dir`。
        :return: 生成器，逐个返回 (文件标识, 原始 DataFrame)。
        """
        if csv_files is None:
            csv_files = _scan_minute_csv_directory(self.csv_dir).files
        if not csv_files:
            LOGGER.warning("未从目录 %s 发现任何指数分时 csv 文件", self.csv_dir)
            return iter(())

        def _iter_frames() -> Iterator[Tuple[str, pd.DataFrame]]:
            for path in csv_files:
                LOGGER.debug("Reading index minute csv: %s", path)
                try:
                    df = _read_minute_csv(
                        Path(path),
                        usecols=["时间", "代码", "名称", "开盘价", "收盘价", "最高价", "最低价", "成交额"],
                        dtype={
                            "代码": "string",
                            "名称": "string",
                            "开盘价": "float64",
                            "收盘价": "float64",
                            "最高价": "float64",
                            "最低价": "float64",
                            "成交额": "float64",
                        },
                        parse_dates=["时间"],
                    )
                except Exception:
                    LOGGER.exception(
                        "Failed to read index minute csv (file skipped): %s",
                        path,
                    )
                    df = pd.DataFrame()
                yield str(path), df

        return _iter_frames()

    def clean(self, raw_data: pd.DataFrame) -> pd.DataFrame:
        """
        清洗指数分时原始数据，并转换为统一字段格式。

        返回列：
        ['code', 'name', 'timestamp', 'timeformat', 'open', 'high', 'low', 'close', 'volume', 'amount']
        """
        if raw_data.empty:
            return raw_data

        df = raw_data
        required_cols = ["时间", "代码", "名称", "开盘价", "收盘价", "最高价", "最低价", "成交额"]
        missing = [c for c in required_cols if c not in df.columns]
        if missing:
            raise ValueError(f"指数分时数据缺失必要列: {missing}")

        if not pd.api.types.is_datetime64_any_dtype(df["时间"]):
            df["时间"] = pd.to_datetime(df["时间"])

        df["code"] = df["代码"].astype(str)
        df["name"] = df["名称"].astype(str)
        df["timeformat"] = df["时间"]
        df["timestamp"] = _datetime64_to_epoch_seconds(df["时间"])

        df["open"] = df["开盘价"].astype("float64", copy=False)
        df["close"] = df["收盘价"].astype("float64", copy=False)
        df["high"] = df["最高价"].astype("float64", copy=False)
        df["low"] = df["最低价"].astype("float64", copy=False)

        # 指数分时原始文件无单独成交量列，这里将 volume 置为 0 占位以满足统一 schema
        df["volume"] = 0.0
        df["amount"] = df["成交额"].astype("float64", copy=False)

        cleaned = df[
            [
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
        ]
        LOGGER.debug("Cleaned index minute data: %d rows", len(cleaned))
        return cleaned


class Stock1MinCsvPipeline(BaseIngestionPipeline):
    """
    个股 1 分钟分时 CSV 导入管道。
    """

    def __init__(self, csv_dir: Path) -> None:
        """
        初始化个股分时导入管道。

        :param csv_dir: 个股分时 CSV 所在目录。
        """
        super().__init__(table_name="stock_1m_bars")
        self.csv_dir = Path(csv_dir)

    def extract(self, csv_files: List[Path] | None = None) -> Iterator[Tuple[str, pd.DataFrame]]:
        """
        以流式方式逐个读取个股分时 CSV 文件。

        :param csv_files: 预先扫描得到的 CSV 列表；为 None 时内部扫描 `self.csv_dir`。
        :return: 生成器，逐个返回 (文件标识, 原始 DataFrame)。
        """
        if csv_files is None:
            csv_files = _scan_minute_csv_directory(self.csv_dir).files
        if not csv_files:
            LOGGER.warning("未从目录 %s 发现任何个股分时 csv 文件", self.csv_dir)
            return iter(())

        def _iter_frames() -> Iterator[Tuple[str, pd.DataFrame]]:
            for path in csv_files:
                LOGGER.debug("Reading stock minute csv: %s", path)
                try:
                    df = _read_minute_csv(
                        Path(path),
                        usecols=["时间", "代码", "名称", "开盘价", "收盘价", "最高价", "最低价", "成交量", "成交额"],
                        dtype={
                            "代码": "string",
                            "名称": "string",
                            "开盘价": "float64",
                            "收盘价": "float64",
                            "最高价": "float64",
                            "最低价": "float64",
                            "成交量": "float64",
                            "成交额": "float64",
                        },
                        parse_dates=["时间"],
                    )
                except Exception:
                    LOGGER.exception(
                        "Failed to read stock minute csv (file skipped): %s",
                        path,
                    )
                    df = pd.DataFrame()
                yield str(path), df

        return _iter_frames()

    def clean(self, raw_data: pd.DataFrame) -> pd.DataFrame:
        """
        清洗个股分时原始数据，并转换为统一字段格式。

        返回列：
        ['code', 'name', 'timestamp', 'timeformat', 'open', 'high', 'low', 'close', 'volume', 'amount']
        """
        if raw_data.empty:
            return raw_data

        df = raw_data
        required_cols = ["时间", "代码", "名称", "开盘价", "收盘价", "最高价", "最低价", "成交量", "成交额"]
        missing = [c for c in required_cols if c not in df.columns]
        if missing:
            raise ValueError(f"个股分时数据缺失必要列: {missing}")

        if not pd.api.types.is_datetime64_any_dtype(df["时间"]):
            df["时间"] = pd.to_datetime(df["时间"])

        df["code"] = _normalize_stock_code_series(df["代码"])
        df["name"] = df["名称"].astype(str)
        df["timeformat"] = df["时间"]
        df["timestamp"] = _datetime64_to_epoch_seconds(df["时间"])

        df["open"] = df["开盘价"].astype("float64", copy=False)
        df["close"] = df["收盘价"].astype("float64", copy=False)
        df["high"] = df["最高价"].astype("float64", copy=False)
        df["low"] = df["最低价"].astype("float64", copy=False)

        df["volume"] = df["成交量"].astype("float64", copy=False)
        df["amount"] = df["成交额"].astype("float64", copy=False)

        cleaned = df[
            [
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
        ]
        LOGGER.debug("Cleaned stock minute data: %d rows", len(cleaned))
        return cleaned


def run_streaming_minute_csv_pipeline(
    pipeline: BaseIngestionPipeline,
    source: str,
    csv_dir: Path,
    *,
    pattern: str = "*.csv",
    recursive: bool = True,
    batch_files: int | None = None,
    batch_max_rows: int | None = None,
    max_files: int | None = None,
    continue_on_error: bool = True,
    resume: bool = True,
) -> None:
    """
    以流式方式执行分时 CSV 导入：逐文件读取、清洗并批量写入数据库。

    :param pipeline: 具体的导入管道实例。
    :param source: 便于日志识别的数据源描述。
    :param csv_dir: CSV 目录。
    :param pattern: 文件匹配模式（默认 *.csv）。
    :param recursive: 是否递归扫描子目录（默认 True）。
    :param batch_files: 每批最多累积多少个文件再落库；为 None 时使用配置默认值。
    :param batch_max_rows: 每批最多累积多少行再落库；为 None 时使用配置默认值。
    :param max_files: 可选，最多处理多少个文件（用于冒烟测试）。
    :param continue_on_error: 单文件异常时是否继续（建议 True，避免全量导入被单点阻断）。
    :param resume: 是否根据导入进度表启用断点续传（默认 True）。
    """
    LOGGER.info("Starting streaming minute csv pipeline for table %s (%s)", pipeline.table_name, source)

    settings = load_settings()
    if batch_files is None:
        batch_files = settings.minute_batch_files
    if batch_max_rows is None:
        batch_max_rows = settings.minute_batch_max_rows

    scan = _scan_minute_csv_directory(Path(csv_dir), pattern=pattern, recursive=recursive)
    csv_files = scan.files
    total_files = scan.total
    if total_files == 0:
        LOGGER.warning("未在目录 %s 中发现可处理的分时 csv 文件", csv_dir)
        return

    if max_files is not None:
        csv_files = csv_files[: max_files]
        total_files = len(csv_files)
        LOGGER.info("已启用 max_files=%d，本次仅处理前 %d 个文件", max_files, total_files)

    batch_rows = 0
    batch_frames: List[pd.DataFrame] = []

    def _flush_batch(conn: object, succeeded_files: int) -> None:
        """
        将当前批次缓存的数据合并后一次性写入数据库。

        :param conn: DuckDB 连接对象（由上层统一管理）。
        :param succeeded_files: 当前已成功处理完成的文件数量。
        """
        nonlocal batch_rows, batch_frames
        if not batch_frames:
            return
        batch_df = pd.concat(batch_frames, ignore_index=True)
        LOGGER.debug(
            "Flushing batch into %s (%d files, %d rows)",
            pipeline.table_name,
            len(batch_frames),
            len(batch_df),
        )
        conn.execute("BEGIN TRANSACTION")
        try:
            pipeline.load(batch_df, conn=conn)
            save_checkpoint(conn, pipeline.table_name, source, succeeded_files)
            conn.execute("COMMIT")
        except Exception:
            conn.execute("ROLLBACK")
            raise
        batch_frames = []
        batch_rows = 0

    processed = 0
    failed = 0
    succeeded = 0
    last_percent = -1

    with get_connection() as conn:
        ensure_checkpoint_table(conn)
        if resume:
            ckpt = load_checkpoint(conn, pipeline.table_name, source)
            if ckpt is not None and ckpt.completed_files > 0:
                skip = min(ckpt.completed_files, len(csv_files))
                if skip:
                    LOGGER.info(
                        "Resuming minute csv pipeline for table %s (%s): skipping first %d/%d files",
                        pipeline.table_name,
                        source,
                        skip,
                        len(csv_files),
                    )
                    csv_files = csv_files[skip:]
                    processed = skip
                    succeeded = skip

        for file_id, raw_df in pipeline.extract(csv_files):
            processed += 1
            try:
                cleaned = pipeline.clean(raw_df)
                succeeded += 1
                if not cleaned.empty:
                    batch_frames.append(cleaned)
                    batch_rows += len(cleaned)
            except Exception:
                failed += 1
                LOGGER.exception(
                    "Pipeline %s (%s) failed on file %s (continue=%s)",
                    pipeline.table_name,
                    source,
                    file_id,
                    continue_on_error,
                )
                if not continue_on_error:
                    raise

            if len(batch_frames) >= batch_files or batch_rows >= batch_max_rows:
                _flush_batch(conn, succeeded_files=succeeded)

            if LOGGER.isEnabledFor(logging.INFO) and total_files > 0:
                percent = int(processed * 100 / total_files)
                if percent != last_percent:
                    LOGGER.info(
                        "Pipeline %s (%s) progress: %3d%% (%d/%d files, failed=%d)",
                        pipeline.table_name,
                        source,
                        percent,
                        processed,
                        total_files,
                        failed,
                    )
                    last_percent = percent

        _flush_batch(conn, succeeded_files=succeeded)

    LOGGER.info(
        "Finished streaming minute csv pipeline for table %s (%s). processed=%d failed=%d",
        pipeline.table_name,
        source,
        processed,
        failed,
    )

