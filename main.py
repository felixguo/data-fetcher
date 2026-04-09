"""Data-Fetcher 主入口程序."""

import asyncio
import logging
import sys
from pathlib import Path

import yaml

# 添加项目根目录到路径
sys.path.insert(0, str(Path(__file__).parent))

from core import FetcherManager
from providers import TushareProvider
from writers import ClickHouseWriter


def setup_logging(level: str = "INFO"):
    """配置日志."""
    logging.basicConfig(
        level=getattr(logging, level.upper()),
        format="%(asctime)s - %(name)s - %(levelname)s - %(message)s",
        datefmt="%Y-%m-%d %H:%M:%S"
    )


def load_config(config_path: str = "config/config.yaml") -> dict:
    """加载配置文件."""
    with open(config_path, "r", encoding="utf-8") as f:
        return yaml.safe_load(f)


async def main():
    """主函数."""
    # 加载配置
    config = load_config()
    
    # 设置日志
    system_config = config.get("system", {})
    setup_logging(system_config.get("log_level", "INFO"))
    
    logger = logging.getLogger("main")
    logger.info("=" * 50)
    logger.info("Quant Data-Fetcher 启动")
    logger.info("=" * 50)
    
    # 创建管理器
    manager_config = {
        "buffer_size": config.get("pipeline", {}).get("buffer_size", 1000),
        "flush_interval": config.get("pipeline", {}).get("flush_interval", 5.0),
        "health_check_interval": config.get("health_check", {}).get("interval", 30)
    }
    manager = FetcherManager(manager_config)
    
    # 注册适配器类
    manager.register_adapter_class("tushare", TushareProvider)
    
    # 配置ClickHouse写入器
    storage_config = config.get("storage", {}).get("clickhouse", {})
    if storage_config.get("enabled", False):
        writer = ClickHouseWriter(
            host=storage_config.get("host", "localhost"),
            port=storage_config.get("port", 8123),
            database=storage_config.get("database", "default"),
            username=storage_config.get("username", "default"),
            password=storage_config.get("password", ""),
            table_name=storage_config.get("table_name", "market_data"),
            create_table=storage_config.get("create_table", True)
        )
        manager.register_writer(writer.write)
        logger.info("已注册 ClickHouse 写入器")
    
    # 创建并配置数据源模块
    providers_config = config.get("providers", {})
    for name, provider_conf in providers_config.items():
        if not provider_conf.get("enabled", False):
            logger.info(f"跳过禁用的模块: {name}")
            continue
            
        provider_type = provider_conf.get("type")
        if not provider_type:
            logger.error(f"模块 {name} 未指定类型")
            continue
        
        try:
            manager.create_adapter(
                name=name,
                provider_type=provider_type,
                provider_config=provider_conf
            )
        except Exception as e:
            logger.error(f"创建模块 {name} 失败: {e}")
    
    # 运行管理器
    try:
        await manager.run_forever()
    except KeyboardInterrupt:
        logger.info("收到中断信号，正在停止...")
        await manager.stop()
    finally:
        # 关闭写入器
        if storage_config.get("enabled", False):
            await writer.close()
    
    logger.info("Quant Data-Fetcher 已停止")


if __name__ == "__main__":
    asyncio.run(main())
