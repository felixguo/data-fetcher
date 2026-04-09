"""ClickHouse Writer - 数据写入ClickHouse数据库."""

from typing import Any, Dict, List, Optional
import logging
import asyncio
from datetime import datetime

logger = logging.getLogger(__name__)

# 尝试导入clickhouse驱动
try:
    import clickhouse_connect
    CLICKHOUSE_AVAILABLE = True
except ImportError:
    CLICKHOUSE_AVAILABLE = False
    logger.warning("clickhouse_connect 未安装，ClickHouseWriter 将以模拟模式运行")


class ClickHouseWriter:
    """
    ClickHouse数据写入器。
    
    负责将批量数据异步写入ClickHouse数据库。
    支持自动建表、批量插入和连接池管理。
    """
    
    def __init__(
        self,
        host: str = "localhost",
        port: int = 8123,
        database: str = "default",
        username: str = "default",
        password: str = "",
        table_name: str = "market_data",
        create_table: bool = True
    ):
        """
        初始化ClickHouse写入器。
        
        Args:
            host: ClickHouse服务器地址
            port: ClickHouse端口
            database: 数据库名
            username: 用户名
            password: 密码
            table_name: 目标表名
            create_table: 是否自动创建表
        """
        self.host = host
        self.port = port
        self.database = database
        self.username = username
        self.password = password
        self.table_name = table_name
        self.create_table = create_table
        
        self._client: Optional[Any] = None
        self._connected = False
        
    async def connect(self) -> bool:
        """
        建立数据库连接。
        
        Returns:
            连接是否成功
        """
        if not CLICKHOUSE_AVAILABLE:
            logger.warning("ClickHouse驱动不可用，使用模拟模式")
            self._connected = True
            return True
            
        try:
            # 使用线程池执行同步连接操作
            loop = asyncio.get_event_loop()
            self._client = await loop.run_in_executor(
                None,
                lambda: clickhouse_connect.get_client(
                    host=self.host,
                    port=self.port,
                    username=self.username,
                    password=self.password,
                    database=self.database
                )
            )
            self._connected = True
            
            if self.create_table:
                await self._ensure_table()
                
            logger.info(f"已连接到 ClickHouse: {self.host}:{self.port}/{self.database}")
            return True
            
        except Exception as e:
            logger.error(f"ClickHouse连接失败: {e}")
            return False
    
    async def _ensure_table(self) -> None:
        """确保目标表存在."""
        if not CLICKHOUSE_AVAILABLE or not self._client:
            return
            
        create_sql = f"""
        CREATE TABLE IF NOT EXISTS {self.table_name} (
            ts DateTime64(3),
            symbol String,
            exchange String,
            data_type String,
            open Float64,
            high Float64,
            low Float64,
            close Float64,
            volume Float64,
            amount Float64,
            adj_factor Float64,
            raw_data String
        ) ENGINE = MergeTree()
        PARTITION BY toYYYYMMDD(ts)
        ORDER BY (symbol, ts)
        TTL ts + INTERVAL 1 MONTH
        SETTINGS index_granularity = 8192
        """
        
        try:
            loop = asyncio.get_event_loop()
            await loop.run_in_executor(None, self._client.command, create_sql)
            logger.info(f"已创建/确认表: {self.table_name}")
        except Exception as e:
            logger.error(f"建表失败: {e}")
    
    async def write(self, batch: List[Dict[str, Any]]) -> None:
        """
        批量写入数据。
        
        Args:
            batch: 数据批次列表
        """
        if not batch:
            return
            
        if not self._connected:
            success = await self.connect()
            if not success:
                logger.error("无法连接到ClickHouse，跳过写入")
                return
        
        # 模拟模式：仅记录日志
        if not CLICKHOUSE_AVAILABLE:
            logger.info(f"[模拟模式] 写入 {len(batch)} 条数据到 {self.table_name}")
            for item in batch[:3]:  # 只显示前3条
                logger.debug(f"  - {item.get('symbol', 'N/A')} @ {item.get('ts', 'N/A')}")
            return
        
        # 准备插入数据
        rows = []
        for item in batch:
            row = (
                item.get("ts", datetime.now()),
                item.get("symbol", ""),
                item.get("exchange", ""),
                item.get("data_type", ""),
                float(item.get("open", 0) or 0),
                float(item.get("high", 0) or 0),
                float(item.get("low", 0) or 0),
                float(item.get("close", 0) or 0),
                float(item.get("volume", 0) or 0),
                float(item.get("amount", 0) or 0),
                float(item.get("adj_factor", 0) or 0),
                str(item.get("raw_data", ""))
            )
            rows.append(row)
        
        try:
            loop = asyncio.get_event_loop()
            await loop.run_in_executor(
                None,
                lambda: self._client.insert(
                    self.table_name,
                    rows,
                    column_names=[
                        "ts", "symbol", "exchange", "data_type",
                        "open", "high", "low", "close", "volume", "amount", "adj_factor", "raw_data"
                    ]
                )
            )
            logger.info(f"成功写入 {len(rows)} 条数据到 {self.table_name}")
            
        except Exception as e:
            logger.error(f"数据写入失败: {e}")
    
    async def close(self) -> None:
        """关闭数据库连接."""
        if self._client and CLICKHOUSE_AVAILABLE:
            try:
                self._client.close()
                logger.info("ClickHouse连接已关闭")
            except Exception as e:
                logger.error(f"关闭连接失败: {e}")
        self._connected = False
