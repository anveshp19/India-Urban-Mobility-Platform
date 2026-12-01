"""Reusable, allowlisted Gold analytics layer."""
from .config import GoldConfig, GOLD_DATASETS
from .pipeline import GoldPipeline, GoldRunResult
from .quality import GoldQualityError, validate_products

__all__ = ["GoldConfig", "GOLD_DATASETS", "GoldPipeline", "GoldRunResult",
           "GoldQualityError", "validate_products"]
