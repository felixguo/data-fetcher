"""Core components for data-fetcher."""

from .adapter import ProviderAdapter, DataType
from .manager import FetcherManager
from .pipeline import DataPipeline

__all__ = ["ProviderAdapter", "DataType", "FetcherManager", "DataPipeline"]
