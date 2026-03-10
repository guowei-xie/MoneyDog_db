"""
项目配置模块。

本项目采用“配置文件优先”的方式管理路径、日志等运行参数，避免硬编码与环境变量依赖。

默认会读取项目根目录下的 `config.ini`；当配置文件不存在时，使用内置默认值。
"""

from __future__ import annotations

import configparser
from dataclasses import dataclass
from functools import lru_cache
from pathlib import Path
from typing import Any, Mapping, Optional


def get_project_root() -> Path:
    """
    获取项目根目录路径。
    """
    return Path(__file__).resolve().parent.parent


def get_default_db_path(project_root: Optional[Path] = None) -> Path:
    """
    获取 DuckDB 默认数据库文件路径。
    """
    root = project_root or get_project_root()
    return root / "data" / "moneydog.duckdb"


def get_default_config_path(project_root: Optional[Path] = None) -> Path:
    """
    获取默认配置文件路径（项目根目录下的 config.ini）。

    :param project_root: 可选的项目根目录；为空时自动推导。
    :return: 配置文件路径。
    """
    root = project_root or get_project_root()
    return root / "config.ini"


def _as_path(value: Any) -> Path:
    """将输入转换为 Path，并做 `~` 展开。"""
    return Path(str(value)).expanduser()


def _resolve_optional_path(project_root: Path, raw: Any) -> Optional[Path]:
    """将配置中的可选路径解析为绝对 Path，空值返回 None。"""
    if not raw:
        return None
    p = _as_path(raw)
    return (project_root / p).resolve() if not p.is_absolute() else p.resolve()


@dataclass(frozen=True)
class Settings:
    """
    项目运行配置。

    - 所有路径均建议使用相对项目根目录的相对路径或绝对路径；
    - 分时数据源当前为本地目录下的 CSV 文件（`index_minute_dir`/`stock_minute_dir`）。
    """

    project_root: Path
    duckdb_path: Path
    index_minute_dir: Optional[Path]
    stock_minute_dir: Optional[Path]
    index_daily_dir: Optional[Path]
    stock_daily_dir: Optional[Path]
    log_level: str
    log_file: Optional[Path]
    # 导入相关的内存控制参数（可通过 config.ini 的 [ingestion] 段配置）
    csv_batch_files: int          # 日线 CSV 导入：每批最多累积多少个文件
    csv_batch_max_rows: int       # 日线 CSV 导入：每批最多累积多少行
    minute_batch_files: int       # 分时 CSV 导入：每批最多累积多少个文件
    minute_batch_max_rows: int    # 分时 CSV 导入：每批最多累积多少行


def _get_table(d: Mapping[str, Any], key: str) -> Mapping[str, Any]:
    v = d.get(key, {})
    return v if isinstance(v, Mapping) else {}


def _ini_to_dict(parser: configparser.ConfigParser) -> dict[str, dict[str, Any]]:
    """
    将 ConfigParser 解析结果转为嵌套字典，供 _parse_settings 使用。

    :param parser: 已读取 INI 的 ConfigParser。
    :return: 形如 {"db": {"path": "..."}, "paths": {...}, "logging": {...}}。
    """
    data: dict[str, dict[str, Any]] = {}
    for section in parser.sections():
        data[section] = dict(parser[section])
    return data


def _get_int(table: Mapping[str, Any], key: str, default: int) -> int:
    """
    从配置表中安全读取整型值。

    :param table: 某一配置段（如 "ingestion"）对应的字典。
    :param key:   键名称。
    :param default: 解析失败或不存在时的默认值。
    :return: 对应的整型配置值。
    """
    raw = table.get(key, None)
    if raw is None:
        return default
    try:
        return int(str(raw).strip())
    except (TypeError, ValueError):
        return default


def _parse_settings(project_root: Path, data: Mapping[str, Any]) -> Settings:
    """
    从配置字典解析 Settings。

    :param project_root: 项目根目录。
    :param data: 由 INI 解析得到的嵌套字典（section -> option -> value）。
    :return: Settings。
    """
    db = _get_table(data, "db")
    paths = _get_table(data, "paths")
    logging_cfg = _get_table(data, "logging")
    ingestion_cfg = _get_table(data, "ingestion")

    duckdb_path_raw = db.get("path", str(get_default_db_path(project_root)))
    duckdb_path = _as_path(duckdb_path_raw)
    if not duckdb_path.is_absolute():
        duckdb_path = (project_root / duckdb_path).resolve()

    index_minute_dir = _resolve_optional_path(project_root, paths.get("index_minute_dir"))
    stock_minute_dir = _resolve_optional_path(project_root, paths.get("stock_minute_dir"))
    index_daily_dir = _resolve_optional_path(project_root, paths.get("index_daily_dir"))
    stock_daily_dir = _resolve_optional_path(project_root, paths.get("stock_daily_dir"))
    log_level = str(logging_cfg.get("level", "INFO")).upper()
    log_file = _resolve_optional_path(project_root, logging_cfg.get("file"))

    # 导入相关内存控制参数，提供合理默认值以兼容现有逻辑
    csv_batch_files = _get_int(ingestion_cfg, "csv_batch_files", 200)
    csv_batch_max_rows = _get_int(ingestion_cfg, "csv_batch_max_rows", 500_000)
    minute_batch_files = _get_int(ingestion_cfg, "minute_batch_files", 25)
    minute_batch_max_rows = _get_int(ingestion_cfg, "minute_batch_max_rows", 200_000)

    return Settings(
        project_root=project_root,
        duckdb_path=duckdb_path,
        index_minute_dir=index_minute_dir,
        stock_minute_dir=stock_minute_dir,
        index_daily_dir=index_daily_dir,
        stock_daily_dir=stock_daily_dir,
        log_level=log_level,
        log_file=log_file,
        csv_batch_files=csv_batch_files,
        csv_batch_max_rows=csv_batch_max_rows,
        minute_batch_files=minute_batch_files,
        minute_batch_max_rows=minute_batch_max_rows,
    )


@lru_cache(maxsize=8)
def load_settings(config_path: Optional[str] = None) -> Settings:
    """
    加载项目配置（带缓存）。

    默认读取项目根目录 `config.ini`；文件不存在时返回默认 Settings。

    :param config_path: 可选配置文件路径字符串；为空时使用默认路径。
    :return: Settings 配置对象。
    """
    project_root = get_project_root()
    cfg_path = _as_path(config_path) if config_path else get_default_config_path(project_root)
    if not cfg_path.is_absolute():
        cfg_path = (project_root / cfg_path).resolve()

    if not cfg_path.exists():
        return _parse_settings(project_root, {})

    parser = configparser.ConfigParser()
    try:
        parser.read(cfg_path, encoding="utf-8")
    except configparser.Error:
        return _parse_settings(project_root, {})

    data = _ini_to_dict(parser)
    return _parse_settings(project_root, data)
