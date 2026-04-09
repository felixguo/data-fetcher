# CLAUDE.md — data-fetcher

Quant Data-Fetcher：A股量化数据模块化采集系统。单进程异步架构，从 Tushare 采集数据批量写入 ClickHouse。

## 项目结构

```
data-fetcher/
├── main.py                    # 入口：加载配置、注册组件、启动 manager
├── config/config.yaml         # 全局配置（唯一配置文件）
├── core/
│   ├── manager.py             # FetcherManager：总控中心
│   ├── adapter.py             # ProviderAdapter（ABC）：provider 基类
│   └── pipeline.py            # DataPipeline：缓冲 + 批量写入
├── providers/
│   └── tushare_provider.py    # TushareProvider：A股K线
├── writers/
│   └── clickhouse_writer.py   # ClickHouseWriter：写入 ClickHouse
└── docker/
    ├── Dockerfile.base              # 基础镜像（依赖层）
    ├── Dockerfile                   # 线上业务镜像
    ├── docker-compose.yml           # 基础配置（公共参数）
    ├── docker-compose.override.yml  # 测试环境（自动加载，挂载代码）
    ├── docker-compose.prod.yml      # 线上环境（指定版本号）
    └── docker-compose-storage.yml   # 存储基础设施（ClickHouse 独立部署）
```

## 镜像中心

私有镜像仓库地址：`10.0.1.100:5000`

镜像命名规范：
- 基础镜像：`10.0.1.100:5000/data-fetcher-base:latest`（独立镜像，依赖层，基本不变）
- 业务镜像：`10.0.1.100:5000/data-fetcher:<版本号>`，版本号从 `0.0.1` 开始

## 运行方式

所有 docker 命令在 `docker/` 目录下执行，或通过 `-f` 指定路径。

```bash
# 首次使用：创建共享网络
docker network create quant-net

# 启动 ClickHouse（独立，可长期运行）
docker compose -f docker-compose-storage.yml up -d

# 本地开发（自动加载 override，挂载代码，无需 build）
docker compose up

# 线上部署
VERSION=1.0.0 docker compose -f docker-compose.yml -f docker-compose.prod.yml up -d
```

```bash
# 本地直接运行（无 Docker）
pip install -r requirements.txt
python main.py
```

### 镜像构建

```bash
# 从项目根目录执行（build context 需要包含 requirements.txt）

# 构建基础镜像（requirements.txt 变更时重新构建）
docker build -f docker/Dockerfile.base -t 10.0.1.100:5000/data-fetcher-base:latest .
docker push 10.0.1.100:5000/data-fetcher-base:latest

# 构建并推送业务镜像
docker build -f docker/Dockerfile -t 10.0.1.100:5000/data-fetcher:0.0.1 .
docker push 10.0.1.100:5000/data-fetcher:0.0.1
```

配置文件 `config/config.yaml` 中需填写 Tushare token 和 ClickHouse 连接信息。

## 架构

数据流：`Tushare API → fetch() → parse() → _emit() → DataPipeline(缓冲) → ClickHouseWriter.write(batch)`

组件职责：
- **FetcherManager**：注册/启动/停止所有 adapter，运行健康监控（默认 30s 间隔）
- **ProviderAdapter**：抽象基类，子类实现 `fetch()` / `parse()` / `_emit()`，内置重试+熔断（health_score 满分 100，成功 +5，失败 -10，归零触发熔断）
- **DataPipeline**：deque 缓冲，满 buffer_size（默认 1000）或每 5s 触发批量 flush
- **ClickHouseWriter**：懒连接，首次 write 时建立连接并自动建表（MergeTree，按日分区，TTL 1 个月）

## 扩展指南

### 新增数据源 Provider

1. 在 `providers/` 新建文件，继承 `ProviderAdapter`
2. 构造函数签名：`__init__(self, name, config, pipeline)` — 基类不含 pipeline 参数，由子类持有
3. 实现三个抽象方法：`fetch()` / `parse()` / `_emit()`
4. 在 `main.py` 调用 `manager.register_adapter_class("type_name", MyProvider)`
5. 在 `config/config.yaml` 的 `providers` 下添加配置块

### 新增写入目标 Writer

1. 实现 `async write(self, batch: List[Dict[str, Any]])` 方法
2. 在 `main.py` 实例化后调用 `manager.register_writer(writer.write)`

## 标准化数据字段

所有 provider 的 `parse()` 输出应包含以下字段（与 ClickHouse 表结构对应）：

| 字段 | 类型 | 说明 |
|------|------|------|
| `ts` | datetime | 时间戳 |
| `symbol` | str | 股票代码（如 000001.SZ） |
| `exchange` | str | 交易所（SZ/SH） |
| `data_type` | str | 数据类型（kline/tick/depth/trade） |
| `open/high/low/close` | float | OHLC |
| `volume` | float | 成交量 |
| `amount` | float | 成交额 |
| `adj_factor` | float | 复权因子 |
| `raw_data` | str | 原始数据 JSON |
| `source` | str | 数据来源标识 |

## 依赖

- `pyyaml` — 配置解析
- `clickhouse-connect` — ClickHouse 驱动
- `tushare` — A股数据（可选，缺失时自动进入模拟模式）

两个外部依赖（tushare、clickhouse-connect）均支持缺包时的模拟模式，便于本地开发调试。
