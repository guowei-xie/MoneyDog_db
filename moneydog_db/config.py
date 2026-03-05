"""
项目配置模块。

目前仅包含 DuckDB 文件路径等基础配置，后续可扩展为从环境变量或配置文件读取。
"""

from pathlib import Path


def get_project_root() -> Path:
    """
    获取项目根目录路径。
    """
    return Path(__file__).resolve().parent.parent


def get_default_db_path() -> Path:
    """
    获取 DuckDB 默认数据库文件路径。
    """
    return get_project_root() / "data" / "moneydog.duckdb"


DUCKDB_PATH: Path = get_default_db_path()

