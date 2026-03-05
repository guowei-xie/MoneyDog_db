"""
数据结构定义模块。

定义用于描述行情数据的基础数据类，便于后续扩展和静态检查。
"""

from dataclasses import dataclass
from datetime import datetime
from typing import Optional


@dataclass
class BarRecord:
    """
    行情 K 线基础结构。

    该结构对应于项目中各类 *bars 表的通用字段。
    """

    code: str
    name: str
    timestamp: int
    timeformat: datetime
    open: float
    high: float
    low: float
    close: float
    volume: float
    amount: float

    # 预留扩展字段（例如来源平台等），后续需要时可使用
    source: Optional[str] = None

