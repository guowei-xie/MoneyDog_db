"""
项目配置模块。

本项目采用“配置文件优先”的方式管理路径、日志等运行参数，避免硬编码与环境变量依赖。

默认会读取项目根目录下的 `config.toml`；当配置文件不存在时，使用内置默认值。
"""

from __future__ import annotations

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
    获取默认配置文件路径（项目根目录下的 config.toml）。

    :param project_root: 可选的项目根目录；为空时自动推导。
    :return: 配置文件路径。
    """
    root = project_root or get_project_root()
    return root / "config.toml"


def _as_path(value: Any) -> Path:
    """
    将输入转换为 Path，并做 `~` 展开。
    """
    return Path(str(value)).expanduser()


@dataclass(frozen=True)
class Settings:
    """
    项目运行配置。

    - 所有路径均建议使用相对项目根目录的相对路径或绝对路径；
    - `index_zip_dir`/`stock_zip_dir` 默认留空，示例入口可按需启用。
    """

    project_root: Path
    duckdb_path: Path
    index_zip_dir: Optional[Path]
    stock_zip_dir: Optional[Path]
    log_level: str
    log_file: Optional[Path]
    qmt_base_url: str
    qmt_token: Optional[str]


def _get_table(d: Mapping[str, Any], key: str) -> Mapping[str, Any]:
    v = d.get(key, {})
    return v if isinstance(v, Mapping) else {}


def _parse_settings(project_root: Path, data: Mapping[str, Any]) -> Settings:
    """
    从 TOML 字典解析 Settings。

    :param project_root: 项目根目录。
    :param data: tomllib 解析后的字典。
    :return: Settings。
    """
    db = _get_table(data, "db")
    paths = _get_table(data, "paths")
    logging_cfg = _get_table(data, "logging")
    qmt_cfg = _get_table(data, "qmt_server")

    duckdb_path_raw = db.get("path", str(get_default_db_path(project_root)))
    duckdb_path = _as_path(duckdb_path_raw)
    if not duckdb_path.is_absolute():
        duckdb_path = (project_root / duckdb_path).resolve()

    index_zip_dir_raw = paths.get("index_zip_dir", None)
    stock_zip_dir_raw = paths.get("stock_zip_dir", None)

    index_zip_dir = None
    if index_zip_dir_raw:
        p = _as_path(index_zip_dir_raw)
        index_zip_dir = (project_root / p).resolve() if not p.is_absolute() else p.resolve()

    stock_zip_dir = None
    if stock_zip_dir_raw:
        p = _as_path(stock_zip_dir_raw)
        stock_zip_dir = (project_root / p).resolve() if not p.is_absolute() else p.resolve()

    log_level = str(logging_cfg.get("level", "INFO")).upper()

    log_file = None
    log_file_raw = logging_cfg.get("file", None)
    if log_file_raw:
        p = _as_path(log_file_raw)
        log_file = (project_root / p).resolve() if not p.is_absolute() else p.resolve()

    qmt_base_url_raw = qmt_cfg.get("base_url", "http://localhost:8000")
    qmt_base_url = str(qmt_base_url_raw).rstrip("/")

    qmt_token_raw = qmt_cfg.get("token", None)
    qmt_token = str(qmt_token_raw) if qmt_token_raw is not None else None

    return Settings(
        project_root=project_root,
        duckdb_path=duckdb_path,
        index_zip_dir=index_zip_dir,
        stock_zip_dir=stock_zip_dir,
        log_level=log_level,
        log_file=log_file,
        qmt_base_url=qmt_base_url,
        qmt_token=qmt_token,
    )


@lru_cache(maxsize=8)
def load_settings(config_path: Optional[str] = None) -> Settings:
    """
    加载项目配置（带缓存）。

    默认读取项目根目录 `config.toml`；文件不存在时返回默认 Settings。

    :param config_path: 可选配置文件路径字符串；为空时使用默认路径。
    :return: Settings 配置对象。
    """
    project_root = get_project_root()
    cfg_path = _as_path(config_path) if config_path else get_default_config_path(project_root)
    if not cfg_path.is_absolute():
        cfg_path = (project_root / cfg_path).resolve()

    if not cfg_path.exists():
        return _parse_settings(project_root, {})

    try:
        import tomllib  # type: ignore[reportMissingImports]  # Python 3.11+
    except ModuleNotFoundError as e:  # pragma: no cover
        raise RuntimeError("当前 Python 版本不支持 tomllib，请升级至 Python 3.11+。") from e

    data = tomllib.loads(cfg_path.read_text(encoding="utf-8"))
    if not isinstance(data, Mapping):
        return _parse_settings(project_root, {})
    return _parse_settings(project_root, data)

