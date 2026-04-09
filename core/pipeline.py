"""Data Pipeline - 数据管道，负责数据标准化和异步推送."""

from typing import Any, Dict, List, Optional, Callable
import asyncio
import logging
from collections import deque

logger = logging.getLogger(__name__)


class DataPipeline:
    """
    数据管道。
    
    负责将抓取到的原始信息进行标准化处理，并异步推送到后端存储。
    引入内存缓冲区（Buffer），采用批量写入降低 I/O 压力。
    """
    
    def __init__(self, buffer_size: int = 1000, flush_interval: float = 5.0):
        """
        初始化数据管道。
        
        Args:
            buffer_size: 缓冲区大小，达到此数量时触发批量写入
            flush_interval: 自动刷新间隔（秒）
        """
        self._buffer: deque = deque(maxlen=buffer_size * 2)
        self._buffer_size = buffer_size
        self._flush_interval = flush_interval
        self._writers: List[Callable[[List[Dict[str, Any]]], None]] = []
        self._running = False
        self._flush_task: Optional[asyncio.Task] = None
        self._lock = asyncio.Lock()
        
    def register_writer(self, writer: Callable[[List[Dict[str, Any]]], None]) -> None:
        """
        注册数据写入器。
        
        Args:
            writer: 写入器函数，接收数据列表作为参数
        """
        self._writers.append(writer)
        logger.info(f"数据管道已注册写入器: {writer.__name__}")
    
    async def start(self) -> None:
        """启动数据管道的定时刷新任务."""
        self._running = True
        self._flush_task = asyncio.create_task(self._flush_loop())
        logger.info("数据管道已启动")
    
    async def stop(self) -> None:
        """停止数据管道，强制刷新缓冲区."""
        self._running = False
        if self._flush_task and not self._flush_task.done():
            self._flush_task.cancel()
            try:
                await self._flush_task
            except asyncio.CancelledError:
                pass
        
        # 强制刷新剩余数据
        await self._force_flush()
        logger.info("数据管道已停止")
    
    async def push(self, data: Dict[str, Any]) -> None:
        """
        推送数据到管道。
        
        Args:
            data: 标准化后的数据
        """
        async with self._lock:
            self._buffer.append(data)
            
        # 达到缓冲区阈值时触发刷新
        if len(self._buffer) >= self._buffer_size:
            await self._force_flush()
    
    async def _flush_loop(self) -> None:
        """定时刷新循环."""
        while self._running:
            try:
                await asyncio.sleep(self._flush_interval)
                await self._force_flush()
            except asyncio.CancelledError:
                break
            except Exception as e:
                logger.error(f"刷新循环错误: {e}")
    
    async def _force_flush(self) -> None:
        """强制刷新缓冲区数据到所有写入器."""
        async with self._lock:
            if not self._buffer:
                return
                
            # 复制并清空缓冲区
            batch = list(self._buffer)
            self._buffer.clear()
        
        if not batch:
            return
            
        # 异步写入所有注册的writer
        for writer in self._writers:
            try:
                if asyncio.iscoroutinefunction(writer):
                    await writer(batch)
                else:
                    writer(batch)
            except Exception as e:
                logger.error(f"写入器 {writer.__name__} 执行失败: {e}")
        
        logger.debug(f"批量写入 {len(batch)} 条数据")
