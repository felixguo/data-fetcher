"""Provider Adapter - 适配器层基类，定义标准化的数据抓取契约."""

from abc import ABC, abstractmethod
from enum import Enum
from typing import Any, Dict, Optional
import asyncio
import logging

logger = logging.getLogger(__name__)


class DataType(Enum):
    """数据类型枚举."""
    KLINE = "kline"           # K线数据
    TICK = "tick"             # 逐笔成交
    DEPTH = "depth"           # 订单簿深度
    TRADE = "trade"           # 成交数据


class ProviderAdapter(ABC):
    """
    数据提供者适配器基类。
    
    所有数据采集模块必须继承此类，实现核心的抓取函数。
    提供标准化的启动、停止、重启和数据清洗接口。
    """
    
    def __init__(self, name: str, config: Dict[str, Any]):
        """
        初始化适配器。
        
        Args:
            name: 模块名称
            config: 配置字典
        """
        self.name = name
        self.config = config
        self._running = False
        self._task: Optional[asyncio.Task] = None
        self._retry_delay = config.get("retry_delay", 5)
        self._max_retries = config.get("max_retries", 3)
        self._health_score = 100  # 健康度评分
        
    @property
    def is_running(self) -> bool:
        """检查模块是否正在运行."""
        return self._running
    
    @property
    def health_score(self) -> int:
        """获取模块健康度评分."""
        return self._health_score
    
    @abstractmethod
    async def fetch(self) -> Optional[Dict[str, Any]]:
        """
        核心数据抓取函数。
        
        Returns:
            抓取到的原始数据，失败时返回None
        """
        pass
    
    @abstractmethod
    def parse(self, raw_data: Dict[str, Any]) -> Optional[Dict[str, Any]]:
        """
        数据解析与标准化。
        
        Args:
            raw_data: 原始数据
            
        Returns:
            标准化后的数据，失败时返回None
        """
        pass
    
    async def start(self) -> None:
        """启动采集模块."""
        if self._running:
            logger.warning(f"[{self.name}] 模块已在运行中")
            return
            
        self._running = True
        self._task = asyncio.create_task(self._run_loop())
        logger.info(f"[{self.name}] 模块已启动")
    
    async def stop(self) -> None:
        """停止采集模块."""
        self._running = False
        if self._task and not self._task.done():
            self._task.cancel()
            try:
                await self._task
            except asyncio.CancelledError:
                pass
        logger.info(f"[{self.name}] 模块已停止")
    
    async def restart(self) -> None:
        """重启采集模块."""
        await self.stop()
        await asyncio.sleep(1)
        await self.start()
        logger.info(f"[{self.name}] 模块已重启")
    
    async def _run_loop(self) -> None:
        """
        核心运行循环。
        
        包含独立的异常捕获环，实现故障隔离。
        """
        retry_count = 0
        
        while self._running:
            try:
                # 执行数据抓取
                raw_data = await self.fetch()
                
                if raw_data is not None:
                    # 解析与标准化
                    parsed_data = self.parse(raw_data)
                    
                    if parsed_data is not None:
                        # 数据输出到管道
                        await self._emit(parsed_data)
                        
                        # 成功时重置重试计数和健康度
                        retry_count = 0
                        self._health_score = min(100, self._health_score + 5)
                
                # 按配置的间隔执行
                interval = self.config.get("interval", 60)
                await asyncio.sleep(interval)
                
            except asyncio.CancelledError:
                break
            except Exception as e:
                # 异常捕获：限制在模块内，触发重连机制
                retry_count += 1
                self._health_score = max(0, self._health_score - 10)
                
                logger.error(f"[{self.name}] 运行时错误 (重试 {retry_count}/{self._max_retries}): {e}")
                
                if retry_count >= self._max_retries:
                    logger.critical(f"[{self.name}] 达到最大重试次数，模块进入熔断状态")
                    self._health_score = 0
                    await self._on_circuit_break()
                    break
                
                await asyncio.sleep(self._retry_delay)
    
    @abstractmethod
    async def _emit(self, data: Dict[str, Any]) -> None:
        """
        输出数据到管道。
        
        Args:
            data: 标准化后的数据
        """
        pass
    
    async def _on_circuit_break(self) -> None:
        """
        熔断回调。
        
        当模块频繁触发重启或数据异常时调用。
        """
        logger.critical(f"[{self.name}] 熔断触发：模块已停止运行，需要人工介入")
        self._running = False
