"""
日志配置模块。

提供统一的日志初始化函数，便于在项目中复用。
"""

import logging
from typing import Optional


def setup_logging(logger_name: Optional[str] = None, level: int = logging.INFO) -> logging.Logger:
    """
    初始化并返回日志记录器。

    :param logger_name: 日志记录器名称，默认使用根记录器。
    :param level: 日志级别，例如 logging.INFO。
    :return: 已配置好的日志记录器实例。
    """
    logger = logging.getLogger(logger_name)

    if not logger.handlers:
        logger.setLevel(level)
        handler = logging.StreamHandler()
        fmt = logging.Formatter(
            "%(asctime)s [%(levelname)s] %(name)s - %(message)s"
        )
        handler.setFormatter(fmt)
        logger.addHandler(handler)

    return logger

