"""
基于压缩分时数据的 1 分钟行情导入管道。

当前支持两类数据源：
- 指数分时：例如 `/Users/xgw/Desktop/指数测试/2024_1min.zip`；
- 个股分时：例如 `/Users/xgw/Desktop/个股测试/2024_1min.zip`。

两类数据的列结构略有差异，本模块分别实现清洗逻辑并统一写入：
- 指数分时 -> `index_1m_bars`；
- 个股分时 -> `stock_1m_bars`。
"""

from __future__ import annotations

from pathlib import Path
from typing import Iterator, List, Tuple
import logging
import re
import zipfile

import pandas as pd

from .base import BaseIngestionPipeline
from ..db import get_connection
from ..logging_utils import setup_logging
from ..config import load_settings


LOGGER = setup_logging(__name__)


def _scan_zip_directory(zip_dir: Path) -> Tuple[List[Path], int]:
    """
    扫描压缩目录，返回 zip 文件列表及其中 csv 文件的大致数量。

    :param zip_dir: 压缩文件所在目录。
    :return: (zip 文件列表, 估算的 csv 文件总数)。
    """
    if not zip_dir.exists():
        raise FileNotFoundError(f"zip 目录不存在: {zip_dir}")

    zip_files = sorted(zip_dir.glob("*_1min.zip"))
    csv_count = 0
    for zip_path in zip_files:
        try:
            with zipfile.ZipFile(zip_path, "r") as zf:
                csv_in_zip = sum(1 for name in zf.namelist() if name.endswith(".csv"))
                csv_count += csv_in_zip
        except zipfile.BadZipFile:
            LOGGER.warning("无法读取 zip 文件（已忽略）: %s", zip_path)

    LOGGER.info(
        "在目录 %s 下发现 %d 个 zip 文件，约 %d 个 csv 资源",
        zip_dir,
        len(zip_files),
        csv_count,
    )
    LOGGER.debug("zip 列表: %s", [p.name for p in zip_files])
    return zip_files, csv_count


def _normalize_stock_code(raw_code: str) -> str:
    """
    将个股代码统一转换为“数字+.+大写市场简称”的标准格式。

    支持的输入示例：
    - 'sh600000' -> '600000.SH'
    - 'sz000001' -> '000001.SZ'
    - '600000.SH' / '000001.SZ' -> 归一化为大写后直接返回。

    :param raw_code: 原始代码字符串。
    :return: 规范化后的代码字符串。
    """
    if raw_code is None:
        return ""

    code = str(raw_code).strip()
    if not code:
        return ""

    # 已经是“数字.字母”的形式时，仅统一字母大写
    m_existing = re.match(r"^(?P<digits>\d{6})\.(?P<market>[a-zA-Z]{2})$", code)
    if m_existing:
        return f"{m_existing.group('digits')}.{m_existing.group('market').upper()}"

    # 将“字母+数字”形式转换为“数字.大写字母”
    m_prefix = re.match(r"^(?P<market>[a-zA-Z]{2})(?P<digits>\d{6})$", code)
    if m_prefix:
        return f"{m_prefix.group('digits')}.{m_prefix.group('market').upper()}"

    # 其他不符合预期的形式原样返回，同时输出一次调试日志便于排查
    LOGGER.debug("Unexpected stock code format encountered: %s", code)
    return code


def _normalize_stock_code_series(code_series: pd.Series) -> pd.Series:
    """
    向量化地归一化个股代码为“数字+.+大写市场简称”的标准格式。

    说明：
    - 该函数用于提升清洗性能，避免逐行 apply 的 Python 开销；
    - 支持 'sh600000' -> '600000.SH'，'600000.sh' -> '600000.SH'。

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

    # 仅统计异常数量，不逐条打印，避免日志 I/O 影响性能
    unexpected = (~mask_existing) & (~mask_prefix) & out.notna() & (out != "")
    unexpected_cnt = int(unexpected.sum())
    if unexpected_cnt:
        LOGGER.debug("Unexpected stock code formats: %d", unexpected_cnt)

    return out.fillna("").astype(str)


class Index1MinZipPipeline(BaseIngestionPipeline):
    """
    指数 1 分钟分时 zip 数据导入管道。

    读取形如 `YYYY_1min.zip` 的压缩包，清洗后写入 `index_1m_bars` 表。
    """

    def __init__(self, zip_dir: Path) -> None:
        """
        初始化指数分时导入管道。

        :param zip_dir: 压缩文件所在目录路径。
        """
        super().__init__(table_name="index_1m_bars")
        self.zip_dir = Path(zip_dir)

    def extract(self, zip_files: List[Path] | None = None) -> Iterator[Tuple[str, pd.DataFrame]]:
        """
        以流式方式从压缩目录中逐个读取指数分时 csv 文件。

        :param zip_files: 预先扫描得到的 zip 文件列表；为 None 时在此方法内部扫描目录。
        :return: 生成器，逐个返回 (文件标识, 原始 DataFrame)。
        """
        if zip_files is None:
            zip_files, _ = _scan_zip_directory(self.zip_dir)
        if not zip_files:
            LOGGER.warning("未从目录 %s 发现任何指数分时 zip 文件", self.zip_dir)
            return iter(())

        def _iter_frames() -> Iterator[Tuple[str, pd.DataFrame]]:
            for zip_path in zip_files:
                LOGGER.info("Reading index minute zip: %s", zip_path)
                LOGGER.debug("Opening zip file for index data: %s", zip_path)
                with zipfile.ZipFile(zip_path, "r") as zf:
                    for name in zf.namelist():
                        if not name.endswith(".csv"):
                            continue
                        LOGGER.debug("Reading index csv from zip: %s::%s", zip_path.name, name)
                        with zf.open(name) as f:
                            df = pd.read_csv(
                                f,
                                usecols=["时间", "代码", "名称", "开盘价", "收盘价", "最高价", "最低价", "成交额"],
                                parse_dates=["时间"],
                                dtype={
                                    "代码": "string",
                                    "名称": "string",
                                    "开盘价": "float64",
                                    "收盘价": "float64",
                                    "最高价": "float64",
                                    "最低价": "float64",
                                    "成交额": "float64",
                                },
                            )
                        yield f"{zip_path.name}:{name}", df

        return _iter_frames()

    def clean(self, raw_data: pd.DataFrame) -> pd.DataFrame:
        """
        清洗指数分时原始数据，并转换为统一字段格式。

        输入数据典型列为：
        ['时间', '代码', '名称', '开盘价', '收盘价', '最高价', '最低价', '成交额', '涨幅', '振幅']

        返回列为：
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
        df["timestamp"] = df["时间"].view("int64") // 10**9

        df["open"] = df["开盘价"].astype("float64", copy=False)
        df["close"] = df["收盘价"].astype("float64", copy=False)
        df["high"] = df["最高价"].astype("float64", copy=False)
        df["low"] = df["最低价"].astype("float64", copy=False)

        # 指数数据文件中无单独成交量列，这里将 volume 置为 0，占位以满足统一 schema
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


class Stock1MinZipPipeline(BaseIngestionPipeline):
    """
    个股 1 分钟分时 zip 数据导入管道。

    读取形如 `YYYY_1min.zip` 的压缩包，清洗后写入 `stock_1m_bars` 表。
    """

    def __init__(self, zip_dir: Path) -> None:
        """
        初始化个股分时导入管道。

        :param zip_dir: 压缩文件所在目录路径。
        """
        super().__init__(table_name="stock_1m_bars")
        self.zip_dir = Path(zip_dir)

    def extract(self, zip_files: List[Path] | None = None) -> Iterator[Tuple[str, pd.DataFrame]]:
        """
        以流式方式从压缩目录中逐个读取个股分时 csv 文件。

        :param zip_files: 预先扫描得到的 zip 文件列表；为 None 时在此方法内部扫描目录。
        :return: 生成器，逐个返回 (文件标识, 原始 DataFrame)。
        """
        if zip_files is None:
            zip_files, _ = _scan_zip_directory(self.zip_dir)
        if not zip_files:
            LOGGER.warning("未从目录 %s 发现任何个股分时 zip 文件", self.zip_dir)
            return iter(())

        def _iter_frames() -> Iterator[Tuple[str, pd.DataFrame]]:
            for zip_path in zip_files:
                LOGGER.info("Reading stock minute zip: %s", zip_path)
                LOGGER.debug("Opening zip file for stock data: %s", zip_path)
                with zipfile.ZipFile(zip_path, "r") as zf:
                    for name in zf.namelist():
                        if not name.endswith(".csv"):
                            continue
                        LOGGER.debug("Reading stock csv from zip: %s::%s", zip_path.name, name)
                        with zf.open(name) as f:
                            df = pd.read_csv(
                                f,
                                usecols=[
                                    "时间",
                                    "代码",
                                    "名称",
                                    "开盘价",
                                    "收盘价",
                                    "最高价",
                                    "最低价",
                                    "成交量",
                                    "成交额",
                                ],
                                parse_dates=["时间"],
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
                            )
                        yield f"{zip_path.name}:{name}", df

        return _iter_frames()


    def clean(self, raw_data: pd.DataFrame) -> pd.DataFrame:
        """
        清洗个股分时原始数据，并转换为统一字段格式。

        输入数据典型列为：
        ['时间', '代码', '名称', '开盘价', '收盘价', '最高价', '最低价', '成交量', '成交额', '涨幅', '振幅']

        返回列为：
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
        # 将个股代码向量化转换为“数字+.+大写市场简称”格式（例如：sh600000 -> 600000.SH）
        df["code"] = _normalize_stock_code_series(df["代码"])
        df["name"] = df["名称"].astype(str)
        df["timeformat"] = df["时间"]
        df["timestamp"] = df["时间"].view("int64") // 10**9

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


def _run_streaming_pipeline(
    pipeline: BaseIngestionPipeline,
    source: str,
    zip_dir: Path,
    *,
    batch_files: int | None = None,
    batch_max_rows: int | None = None,
) -> None:
    """
    以流式方式执行管道：逐个小批次提取、清洗并写入数据库。

    :param pipeline: 具体的导入管道实例。
    :param source:   便于日志识别的数据源描述。
    """
    LOGGER.info("Starting streaming pipeline for table %s (%s)", pipeline.table_name, source)

    # 若未显式指定批次大小，则从全局配置中读取默认值
    settings = load_settings()
    if batch_files is None:
        batch_files = settings.minute_batch_files
    if batch_max_rows is None:
        batch_max_rows = settings.minute_batch_max_rows

    # 预估总文件数用于进度条展示
    zip_files, total_chunks = _scan_zip_directory(zip_dir)
    if not zip_files or total_chunks == 0:
        LOGGER.warning("未在目录 %s 中发现可处理的 csv 资源", zip_dir)
        return

    batch_files = 25
    batch_max_rows = 200_000
    batch_rows = 0
    batch_frames: List[pd.DataFrame] = []

    def _flush_batch(conn: object) -> None:
        """
        将当前批次缓存的数据合并后一次性写入数据库。

        :param conn: DuckDB 连接对象（由上层统一管理）。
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
        pipeline.load(batch_df, conn=conn)
        batch_frames = []
        batch_rows = 0

    chunk_idx = 0
    last_percent = -1
    with get_connection() as conn:
        conn.execute("BEGIN TRANSACTION")
        try:
            for file_id, raw_df in pipeline.extract(zip_files):
                chunk_idx += 1
                LOGGER.debug(
                    "Pipeline %s processing chunk #%d from %s (%d rows)",
                    pipeline.table_name,
                    chunk_idx,
                    file_id,
                    len(raw_df),
                )
                cleaned = pipeline.clean(raw_df)
                LOGGER.debug(
                    "Pipeline %s cleaned chunk #%d from %s (%d rows)",
                    pipeline.table_name,
                    chunk_idx,
                    file_id,
                    len(cleaned),
                )

                if not cleaned.empty:
                    batch_frames.append(cleaned)
                    batch_rows += len(cleaned)

                if len(batch_frames) >= batch_files or batch_rows >= batch_max_rows:
                    _flush_batch(conn)

                # 仅在 info 级别下输出简洁进度条，不打印每个文件的详细信息
                if LOGGER.isEnabledFor(logging.INFO) and total_chunks > 0:
                    percent = int(chunk_idx * 100 / total_chunks)
                    if percent != last_percent:
                        LOGGER.info(
                            "Pipeline %s (%s) progress: %3d%% (%d/%d files)",
                            pipeline.table_name,
                            source,
                            percent,
                            chunk_idx,
                            total_chunks,
                        )
                        last_percent = percent

            _flush_batch(conn)
            conn.execute("COMMIT")
        except Exception:
            conn.execute("ROLLBACK")
            raise

    LOGGER.info("Finished streaming pipeline for table %s (%s)", pipeline.table_name, source)

