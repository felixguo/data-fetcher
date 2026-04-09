"""Tushare Provider - Tushare股票数据获取模块."""

from typing import Any, Dict, List, Optional
import asyncio
import logging
import json
from datetime import datetime, timedelta
from core.adapter import ProviderAdapter, DataType
from core.pipeline import DataPipeline

logger = logging.getLogger(__name__)

# 尝试导入tushare
try:
    import tushare as ts
    TUSHARE_AVAILABLE = True
except ImportError:
    TUSHARE_AVAILABLE = False
    logger.warning("tushare 未安装，TushareProvider 将以模拟模式运行")


class TushareProvider(ProviderAdapter):
    """
    Tushare数据提供者。
    
    实现A股K线数据获取，支持日线、分钟线等多种频率。
    """
    
    def __init__(self, name: str, config: Dict[str, Any], pipeline: DataPipeline):
        """
        初始化Tushare提供者。
        
        Args:
            name: 模块名称
            config: 配置字典
                - token: Tushare API token
                - symbols: 股票代码列表
                - freq: 数据频率 (D=日线, W=周线, M=月线, 1min/5min/15min/30min/60min)
                - exchange: 交易所代码 (SZ/SH)
            pipeline: 数据管道实例
        """
        super().__init__(name, config)
        self._pipeline = pipeline
        self._pro: Optional[Any] = None
        
        # 配置参数
        self._token = config.get("token", "")
        self._symbols: List[str] = config.get("symbols", ["000001.SZ"])
        self._freq = config.get("freq", "D")
        self._exchange = config.get("exchange", "SZ")
        
        # 追踪每只股票的最后更新时间
        self._last_update: Dict[str, datetime] = {}
        
    def _init_client(self) -> bool:
        """初始化Tushare客户端."""
        if not TUSHARE_AVAILABLE:
            return True  # 模拟模式
            
        if not self._token:
            logger.error(f"[{self.name}] 未配置Tushare token")
            return False
            
        try:
            self._pro = ts.pro_api(self._token)
            logger.info(f"[{self.name}] Tushare客户端初始化成功")
            return True
        except Exception as e:
            logger.error(f"[{self.name}] Tushare客户端初始化失败: {e}")
            return False
    
    async def fetch(self) -> Optional[Dict[str, Any]]:
        """
        获取股票K线数据。
        
        Returns:
            包含所有股票数据的字典
        """
            
        if self._pro is None:
            if not self._init_client():
                return None
        
        all_data = []
        
        for symbol in self._symbols:
            try:
                # 确定日期范围
                end_date = datetime.now()
                start_date = self._last_update.get(symbol, end_date - timedelta(days=30))
                start_str = start_date.strftime("%Y%m%d")
                end_str = end_date.strftime("%Y%m%d")

                # 获取不复权K线
                df = ts.pro_bar(
                    ts_code=symbol,
                    api=self._pro,
                    start_date=start_str,
                    end_date=end_str,
                    freq=self._freq,
                    adj=None
                )

                if df is None or df.empty:
                    continue

                # 获取复权因子
                adj_df = self._pro.adj_factor(
                    ts_code=symbol,
                    start_date=start_str,
                    end_date=end_str
                )

                # 将复权因子按 trade_date 合并进K线数据
                if adj_df is not None and not adj_df.empty:
                    adj_map = dict(zip(adj_df["trade_date"], adj_df["adj_factor"]))
                    df["adj_factor"] = df["trade_date"].map(adj_map)
                else:
                    df["adj_factor"] = None

                records = df.to_dict("records")
                all_data.extend(records)
                self._last_update[symbol] = end_date
                logger.debug(f"[{self.name}] 成功获取 {symbol} 的 {len(records)} 条数据")

            except Exception as e:
                logger.error(f"[{self.name}] 获取 {symbol} 数据失败: {e}")
                continue
        
        if all_data:
            return {
                "data": all_data,
                "count": len(all_data),
                "timestamp": datetime.now().isoformat()
            }
        return None
    
    def parse(self, raw_data: Dict[str, Any]) -> Optional[Dict[str, Any]]:
        """
        解析并标准化数据。
        
        Args:
            raw_data: 原始数据
            
        Returns:
            标准化后的数据字典
        """
        if not raw_data or "data" not in raw_data:
            return None
        
        records = raw_data["data"]
        
        parsed_records = []
        
        for record in records:
            try:
                # 解析日期
                if "trade_date" in record:
                    trade_date = str(record["trade_date"])
                    ts = datetime.strptime(trade_date, "%Y%m%d")
                else:
                    ts = datetime.now()
                
                # 标准化字段
                parsed = {
                    "ts": ts,
                    "symbol": record.get("ts_code", ""),
                    "exchange": self._exchange,
                    "data_type": DataType.KLINE.value,
                    "open": float(record.get("open", 0) or 0),
                    "high": float(record.get("high", 0) or 0),
                    "low": float(record.get("low", 0) or 0),
                    "close": float(record.get("close", 0) or 0),
                    "volume": float(record.get("vol", 0) or 0),
                    "amount": float(record.get("amount", 0) or 0),
                    "adj_factor": float(record.get("adj_factor", 0) or 0),
                    "raw_data": json.dumps(record, ensure_ascii=False),
                    "source": "tushare"
                }
                
                parsed_records.append(parsed)
                
            except Exception as e:
                logger.error(f"[{self.name}] 数据解析失败: {e}, record: {record}")
                continue
        
        if parsed_records:
            return {
                "records": parsed_records,
                "count": len(parsed_records),
                "source": "tushare"
            }
        
        return None
    
    async def _emit(self, data: Dict[str, Any]) -> None:
        """
        输出数据到管道。
        
        Args:
            data: 标准化后的数据
        """
        if "records" in data:
            for record in data["records"]:
                await self._pipeline.push(record)
            logger.debug(f"[{self.name}] 已推送 {len(data['records'])} 条数据到管道")
