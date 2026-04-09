"""Fetcher Manager - 总控中心，负责系统调度和生命周期管理."""

from typing import Any, Dict, List, Optional, Type
import asyncio
import logging
import signal
from .adapter import ProviderAdapter
from .pipeline import DataPipeline

logger = logging.getLogger(__name__)


class FetcherManager:
    """
    数据获取总控中心。
    
    负责初始化配置环境、注册各数据源模块、分发运行信号以及监控全局生命周期。
    采用"中心化调度 + 去中心化执行"的进程内模型。
    """
    
    def __init__(self, config: Dict[str, Any]):
        """
        初始化管理器。
        
        Args:
            config: 全局配置字典
        """
        self.config = config
        self._adapters: Dict[str, ProviderAdapter] = {}
        self._adapter_classes: Dict[str, Type[ProviderAdapter]] = {}
        self._pipeline = DataPipeline(
            buffer_size=config.get("buffer_size", 1000),
            flush_interval=config.get("flush_interval", 5.0)
        )
        self._running = False
        self._health_check_task: Optional[asyncio.Task] = None
        
    def register_adapter_class(self, name: str, adapter_class: Type[ProviderAdapter]) -> None:
        """
        注册适配器类。
        
        Args:
            name: 适配器标识名
            adapter_class: 适配器类
        """
        self._adapter_classes[name] = adapter_class
        logger.info(f"已注册适配器类: {name}")
    
    def register_writer(self, writer) -> None:
        """
        注册数据写入器到管道。
        
        Args:
            writer: 数据写入器函数
        """
        self._pipeline.register_writer(writer)
    
    def create_adapter(self, name: str, provider_type: str, provider_config: Dict[str, Any]) -> ProviderAdapter:
        """
        创建适配器实例。
        
        Args:
            name: 模块名称
            provider_type: 适配器类型（已注册的类名）
            provider_config: 提供者配置
            
        Returns:
            适配器实例
        """
        if provider_type not in self._adapter_classes:
            raise ValueError(f"未知的适配器类型: {provider_type}")
        
        adapter_class = self._adapter_classes[provider_type]
        adapter = adapter_class(name, provider_config, self._pipeline)
        self._adapters[name] = adapter
        
        logger.info(f"已创建适配器实例: {name} (类型: {provider_type})")
        return adapter
    
    async def start(self) -> None:
        """启动所有已注册的模块."""
        if self._running:
            logger.warning("管理器已在运行中")
            return
            
        self._running = True
        
        # 启动数据管道
        await self._pipeline.start()
        
        # 启动所有适配器
        for name, adapter in self._adapters.items():
            await adapter.start()
        
        # 启动健康度监控
        self._health_check_task = asyncio.create_task(self._health_check_loop())
        
        logger.info("Fetcher Manager 已启动，所有模块运行中")
    
    async def stop(self) -> None:
        """停止所有模块."""
        self._running = False
        
        # 停止健康度监控
        if self._health_check_task and not self._health_check_task.done():
            self._health_check_task.cancel()
            try:
                await self._health_check_task
            except asyncio.CancelledError:
                pass
        
        # 停止所有适配器
        for name, adapter in self._adapters.items():
            await adapter.stop()
        
        # 停止数据管道
        await self._pipeline.stop()
        
        logger.info("Fetcher Manager 已停止")
    
    async def start_adapter(self, name: str) -> None:
        """
        启动指定模块。
        
        Args:
            name: 模块名称
        """
        if name not in self._adapters:
            raise ValueError(f"未知的模块: {name}")
        await self._adapters[name].start()
    
    async def stop_adapter(self, name: str) -> None:
        """
        停止指定模块。
        
        Args:
            name: 模块名称
        """
        if name not in self._adapters:
            raise ValueError(f"未知的模块: {name}")
        await self._adapters[name].stop()
    
    def get_adapter_status(self) -> Dict[str, Dict[str, Any]]:
        """
        获取所有模块状态。
        
        Returns:
            模块状态字典
        """
        return {
            name: {
                "running": adapter.is_running,
                "health_score": adapter.health_score
            }
            for name, adapter in self._adapters.items()
        }
    
    async def _health_check_loop(self) -> None:
        """
        健康度监控循环。
        
        监控各模块健康度评分，对异常模块进行报警或熔断。
        """
        check_interval = self.config.get("health_check_interval", 30)
        
        while self._running:
            try:
                await asyncio.sleep(check_interval)
                
                for name, adapter in self._adapters.items():
                    score = adapter.health_score
                    
                    if score == 0:
                        logger.critical(f"[健康监控] {name} 已熔断，建议人工介入检查")
                    elif score < 30:
                        logger.warning(f"[健康监控] {name} 健康度极低 ({score})，即将熔断")
                    elif score < 60:
                        logger.warning(f"[健康监控] {name} 健康度较低 ({score})")
                        
            except asyncio.CancelledError:
                break
            except Exception as e:
                logger.error(f"健康监控错误: {e}")
    
    async def run_forever(self) -> None:
        """运行直到收到终止信号."""
        loop = asyncio.get_event_loop()
        
        # 设置信号处理
        for sig in (signal.SIGINT, signal.SIGTERM):
            loop.add_signal_handler(sig, lambda: asyncio.create_task(self.stop()))
        
        # 启动
        await self.start()
        
        # 保持运行
        try:
            while self._running:
                await asyncio.sleep(1)
        except asyncio.CancelledError:
            pass
        finally:
            await self.stop()
