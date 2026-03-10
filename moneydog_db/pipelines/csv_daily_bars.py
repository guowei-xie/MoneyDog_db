"""
基于本地 CSV 的日线行情导入管道。

数据来源：
- 个股前复权日线：`daily_qfq/*.csv`
- 指数日线：`指数_日_kline/*.csv`

目标表（与 `moneydog_db.db.init_schema` 保持一致）：
- 个股日线 -> `stock_1day_bars`
- 指数日线 -> `index_1day_bars`
"""

from __future__ import annotations

from dataclasses import dataclass
import logging
from pathlib import Path
from typing import Callable, Iterator, List, Tuple

import pandas as pd

from .base import BaseIngestionPipeline
from ..ingestion_state import ensure_checkpoint_table, load_checkpoint, save_checkpoint
from ..db import get_connection
from ..logging_utils import setup_logging
from ..config import load_settings


LOGGER = setup_logging(__name__)


@dataclass(frozen=True)
class CsvScanResult:
    """
    CSV 扫描结果。

    :param files: 发现的 CSV 文件列表（按文件名排序）。
    :param total: 文件总数。
    """

    files: List[Path]
    total: int


def _scan_csv_directory(csv_dir: Path, pattern: str = "*.csv") -> CsvScanResult:
    """
    扫描目录下的 CSV 文件。

    :param csv_dir: CSV 文件目录。
    :param pattern: 文件匹配模式（默认 *.csv）。
    :return: CsvScanResult。
    """
    p = Path(csv_dir)
    if not p.exists():
        raise FileNotFoundError(f"CSV 目录不存在: {p}")
    files = sorted(p.glob(pattern))
    LOGGER.info("在目录 %s 下发现 %d 个 csv 文件（pattern=%s）", p, len(files), pattern)
    return CsvScanResult(files=files, total=len(files))


def _infer_cn_stock_market_from_digits(digits: str) -> str:
    """
    根据 A 股常见规则从 6 位数字代码推断市场后缀。

    规则（实践性约定）：
    - 6xxxxx -> SH
    - 0xxxxx / 3xxxxx -> SZ
    - 其余（含 8/4/9 开头，如 920xxx）-> BJ

    :param digits: 6 位数字股票代码。
    :return: 市场后缀（SH/SZ/BJ）。
    """
    if len(digits) != 6 or not digits.isdigit():
        return ""
    if digits.startswith("6"):
        return "SH"
    if digits.startswith(("0", "3")):
        return "SZ"
    return "BJ"


def _normalize_stock_code_daily_series(code_series: pd.Series) -> pd.Series:
    """
    将个股日线代码归一化为“数字+.+大写市场简称”的标准格式。

    支持：
    - 'sh600000' -> '600000.SH'
    - '600000.SH' / '600000.sh' -> '600000.SH'
    - '600000' -> '600000.SH'（按数字推断市场）

    :param code_series: 原始代码列（Series）。
    :return: 归一化后的代码列（Series）。
    """
    s = code_series.astype("string").str.strip()

    existing = s.str.extract(
        r"^(?P<digits>\d{6})\.(?P<market>[A-Za-z]{2})$",
        expand=True,
    )
    prefix = s.str.extract(
        r"^(?P<market>[A-Za-z]{2})(?P<digits>\d{6})$",
        expand=True,
    )
    digits_only = s.str.extract(r"^(?P<digits>\d{6})$", expand=True)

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

    mask_digits = (~mask_existing) & (~mask_prefix) & digits_only["digits"].notna()
    if mask_digits.any():
        inferred_market = digits_only["digits"].map(_infer_cn_stock_market_from_digits)
        out = out.where(~mask_digits, digits_only["digits"] + "." + inferred_market)

    unexpected = (~mask_existing) & (~mask_prefix) & (~mask_digits) & out.notna() & (out != "")
    unexpected_cnt = int(unexpected.sum())
    if unexpected_cnt:
        LOGGER.debug("Unexpected daily stock code formats: %d", unexpected_cnt)

    return out.fillna("").astype(str)


def _coerce_float64(s: pd.Series) -> pd.Series:
    """
    将 Series 安全转换为 float64（无法解析时置 NaN）。

    :param s: 输入序列。
    :return: float64 序列。
    """
    return pd.to_numeric(s, errors="coerce").astype("float64")


def _fix_tiny_scientific_noise(volume: pd.Series, eps: float = 1e-12) -> pd.Series:
    """
    修正极小的科学计数噪声值（例如 5.877e-39），将其视为 0。

    :param volume: 成交量序列。
    :param eps: 绝对值小于 eps 的数视为 0。
    :return: 修正后的序列。
    """
    v = volume.astype("float64")
    return v.where(v.abs() >= eps, 0.0)


def _datetime64_to_epoch_seconds(dt_series: pd.Series) -> pd.Series:
    """
    将 datetime64[ns] 序列转换为 Unix epoch 秒（int64）。

    说明：
    - pandas 3.x 不再支持 `Series.view("int64")`，因此这里统一使用 `astype("int64")`。
    - 该转换假设输入为 datetime64[ns]（无时区）；用于日线时通常为当日 00:00:00。

    :param dt_series: datetime64[ns] 序列。
    :return: epoch 秒序列（int64）。
    """
    return (dt_series.astype("int64") // 10**9).astype("int64")


def _delete_then_insert_by_code_timestamp(
    conn: object,
    table_name: str,
    df: pd.DataFrame,
) -> None:
    """
    按 (code, timestamp) 幂等覆盖写入表：先删后插。

    :param conn: DuckDB 连接对象。
    :param table_name: 目标表名。
    :param df: 待写入的标准行情 DataFrame。
    """
    insert_sql = f"""
    INSERT INTO {table_name}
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
    delete_sql = f"""
    DELETE FROM {table_name}
    USING tmp_df
    WHERE {table_name}.code = tmp_df.code
      AND {table_name}.timestamp = tmp_df.timestamp
    """
    conn.register("tmp_df", df)
    conn.execute(delete_sql)
    conn.execute(insert_sql)
    conn.unregister("tmp_df")


class _Base1DayCsvPipeline(BaseIngestionPipeline):
    """
    日线 CSV 导入基类（抽象公共 extract/clean/load 逻辑）。

    子类只需要提供：
    - 目标表名；
    - CSV 列定义（usecols/dtype/date_col/code_col/name_col）；
    - 个股代码是否需要归一化（code_normalizer）。
    """

    def __init__(
        self,
        *,
        table_name: str,
        csv_dir: Path,
        usecols: List[str],
        dtype: dict[str, str],
        date_col: str,
        code_col: str,
        name_col: str | None,
        code_normalizer: Callable[[pd.Series], pd.Series],
        name_default: str = "",
    ) -> None:
        """
        初始化日线 CSV 导入基类。

        :param table_name: DuckDB 目标表名称。
        :param csv_dir: CSV 目录。
        :param usecols: 读取 CSV 的列白名单。
        :param dtype: pandas read_csv 的 dtype 映射。
        :param date_col: 日期列名。
        :param code_col: 代码列名。
        :param name_col: 名称列名；若无名称列则传 None。
        :param code_normalizer: 代码归一化函数（向量化）。
        :param name_default: 当 name_col 为 None 时填充的默认名称。
        """
        super().__init__(table_name=table_name)
        self.csv_dir = Path(csv_dir)
        self._usecols = list(usecols)
        self._dtype = dict(dtype)
        self._date_col = date_col
        self._code_col = code_col
        self._name_col = name_col
        self._code_normalizer = code_normalizer
        self._name_default = name_default

    def extract(self, csv_files: List[Path] | None = None) -> Iterator[Tuple[str, pd.DataFrame]]:
        """
        以流式方式逐个读取日线 CSV 文件。

        :param csv_files: 预先扫描得到的 CSV 列表；为 None 时内部扫描 `self.csv_dir`。
        :return: 生成器，逐个返回 (文件标识, 原始 DataFrame)。
        """
        if csv_files is None:
            csv_files = _scan_csv_directory(self.csv_dir).files
        if not csv_files:
            LOGGER.warning("未从目录 %s 发现任何日线 csv 文件", self.csv_dir)
            return iter(())

        def _iter_frames() -> Iterator[Tuple[str, pd.DataFrame]]:
            for path in csv_files:
                LOGGER.debug("Reading daily csv: %s", path)
                df = pd.read_csv(
                    path,
                    usecols=self._usecols,
                    parse_dates=[self._date_col],
                    dtype=self._dtype,
                    encoding="utf-8",
                    encoding_errors="replace",
                )
                yield path.name, df

        return _iter_frames()

    def clean(self, raw_data: pd.DataFrame) -> pd.DataFrame:
        """
        清洗日线原始数据，并转换为统一字段格式。

        返回列：
        ['code','name','timestamp','timeformat','open','high','low','close','volume','amount']
        """
        if raw_data.empty:
            return raw_data

        required_cols = list(self._usecols)
        missing = [c for c in required_cols if c not in raw_data.columns]
        if missing:
            raise ValueError(f"日线数据缺失必要列: {missing}")

        df = raw_data
        if not pd.api.types.is_datetime64_any_dtype(df[self._date_col]):
            df[self._date_col] = pd.to_datetime(df[self._date_col])

        df["timeformat"] = df[self._date_col].dt.normalize()
        df["timestamp"] = _datetime64_to_epoch_seconds(df["timeformat"])
        df["code"] = self._code_normalizer(df[self._code_col])

        if self._name_col:
            df["name"] = df[self._name_col].astype(str)
        else:
            df["name"] = self._name_default

        df["open"] = _coerce_float64(df["开盘"])
        df["close"] = _coerce_float64(df["收盘"])
        df["high"] = _coerce_float64(df["最高"])
        df["low"] = _coerce_float64(df["最低"])
        df["volume"] = _fix_tiny_scientific_noise(_coerce_float64(df["成交量"])).fillna(0.0)
        df["amount"] = _coerce_float64(df["成交额"]).fillna(0.0)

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
        LOGGER.debug("Cleaned daily data for %s: %d rows", self.table_name, len(cleaned))
        return cleaned

    def load(self, df: pd.DataFrame, conn: object | None = None) -> None:
        """
        将清洗后的日线数据写入 DuckDB，并做幂等去重（按 code+timestamp 覆盖）。

        :param df: 已清洗 DataFrame。
        :param conn: 可选 DuckDB 连接。
        """
        if df.empty:
            LOGGER.warning("No data to load into table %s", self.table_name)
            return

        if conn is None:
            with get_connection() as _conn:
                _delete_then_insert_by_code_timestamp(_conn, self.table_name, df)
            return

        _delete_then_insert_by_code_timestamp(conn, self.table_name, df)


class Stock1DayCsvPipeline(_Base1DayCsvPipeline):
    """
    个股日线 CSV 导入管道。

    读取形如 `000001_daily_qfq.csv` 的个股前复权日线，清洗后写入 `stock_1day_bars`。
    """

    def __init__(self, csv_dir: Path) -> None:
        """
        初始化个股日线 CSV 导入管道。

        :param csv_dir: 个股日线 CSV 所在目录。
        """
        super().__init__(
            table_name="stock_1day_bars",
            csv_dir=csv_dir,
            usecols=["日期", "股票代码", "开盘", "收盘", "最高", "最低", "成交量", "成交额"],
            dtype={
                "股票代码": "string",
                "开盘": "float64",
                "收盘": "float64",
                "最高": "float64",
                "最低": "float64",
                "成交量": "float64",
                "成交额": "float64",
            },
            date_col="日期",
            code_col="股票代码",
            name_col=None,
            code_normalizer=_normalize_stock_code_daily_series,
            name_default="",
        )


class Index1DayCsvPipeline(_Base1DayCsvPipeline):
    """
    指数日线 CSV 导入管道。

    读取形如 `399001_日.csv` 的指数日线，清洗后写入 `index_1day_bars`。
    """

    def __init__(self, csv_dir: Path) -> None:
        """
        初始化指数日线 CSV 导入管道。

        :param csv_dir: 指数日线 CSV 所在目录。
        """
        super().__init__(
            table_name="index_1day_bars",
            csv_dir=csv_dir,
            usecols=["日期", "代码", "名称", "开盘", "收盘", "最高", "最低", "成交量", "成交额"],
            dtype={
                "代码": "string",
                "名称": "string",
                "开盘": "float64",
                "收盘": "float64",
                "最高": "float64",
                "最低": "float64",
                "成交量": "float64",
                "成交额": "float64",
            },
            date_col="日期",
            code_col="代码",
            name_col="名称",
            code_normalizer=lambda s: s.astype("string").fillna("").astype(str).str.strip(),
        )


def run_streaming_csv_pipeline(
    pipeline: BaseIngestionPipeline,
    source: str,
    csv_dir: Path,
    pattern: str = "*.csv",
    *,
    batch_files: int | None = None,
    batch_max_rows: int | None = None,
    max_files: int | None = None,
    continue_on_error: bool = True,
    resume: bool = True,
) -> None:
    """
    以流式方式执行 CSV 导入：逐文件读取、清洗并批量写入数据库。

    :param pipeline: 具体的导入管道实例。
    :param source: 便于日志识别的数据源描述。
    :param csv_dir: CSV 目录。
    :param pattern: 文件匹配模式（默认 *.csv）。
    :param batch_files: 每批最多累积多少个文件再落库；为 None 时使用配置默认值。
    :param batch_max_rows: 每批最多累积多少行再落库；为 None 时使用配置默认值。
    :param max_files: 可选，最多处理多少个文件（用于冒烟测试）。
    :param continue_on_error: 单文件异常时是否继续（建议 True，避免全量导入被单点阻断）。
    :param resume: 是否根据导入进度表启用断点续传（默认 True）。
    """
    LOGGER.info("Starting streaming csv pipeline for table %s (%s)", pipeline.table_name, source)

    # 若调用方未显式指定批次大小，则从配置中读取默认值
    settings = load_settings()
    if batch_files is None:
        batch_files = settings.csv_batch_files
    if batch_max_rows is None:
        batch_max_rows = settings.csv_batch_max_rows

    scan = _scan_csv_directory(Path(csv_dir), pattern=pattern)
    csv_files = scan.files
    total_files = scan.total
    if total_files == 0:
        LOGGER.warning("未在目录 %s 中发现可处理的 csv 文件", csv_dir)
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
                        "Resuming csv pipeline for table %s (%s): skipping first %d/%d files",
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
        "Finished streaming csv pipeline for table %s (%s). processed=%d failed=%d",
        pipeline.table_name,
        source,
        processed,
        failed,
    )

