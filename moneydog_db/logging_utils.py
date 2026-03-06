"""
日志配置模块。

提供统一的日志初始化函数，便于在项目中复用。
"""

import logging
from pathlib import Path
from typing import Optional

from .config import load_settings


def _parse_level(level_name: str) -> int:
    """
    解析日志级别名称为 logging 常量。

    :param level_name: 例如 "INFO"、"DEBUG"。
    :return: logging level 数值。
    """
    return int(getattr(logging, level_name.upper(), logging.INFO))


def setup_logging(logger_name: Optional[str] = None, level: Optional[int] = None) -> logging.Logger:
    """
    初始化并返回日志记录器。

    :param logger_name: 日志记录器名称，默认使用根记录器。
    :param level: 日志级别（可选）；为空时从配置文件读取，默认 INFO。
    :return: 已配置好的日志记录器实例。
    """
    settings = load_settings()
    effective_level = level if level is not None else _parse_level(settings.log_level)
    logger = logging.getLogger(logger_name)

    if not logger.handlers:
        logger.setLevel(effective_level)

        handlers: list[logging.Handler] = []
        handlers.append(logging.StreamHandler())

        if settings.log_file is not None:
            log_path: Path = settings.log_file
            log_path.parent.mkdir(parents=True, exist_ok=True)
            handlers.append(logging.FileHandler(log_path, encoding="utf-8"))

        fmt = logging.Formatter(
            "%(asctime)s [%(levelname)s] %(name)s - %(message)s"
        )
        for h in handlers:
            h.setFormatter(fmt)
            logger.addHandler(h)

    return logger

