"""The Analytics Engine capability: its runtime around Analyze (guide Chapter 6)."""

from u6g.ae.quality import DEGRADING_FLAGS, InputQuality, input_quality
from u6g.ae.runtime import (
    REASON_CODES,
    AnalyticsEvent,
    AnalyticsRuntime,
    AnalyticsSituation,
    ConfigurationError,
    FeatureSource,
    GatewayUnavailable,
    ModelGateway,
    ModelHealth,
    check_settings,
    metric_name,
)

__all__ = [
    "DEGRADING_FLAGS",
    "REASON_CODES",
    "AnalyticsEvent",
    "AnalyticsRuntime",
    "AnalyticsSituation",
    "ConfigurationError",
    "FeatureSource",
    "GatewayUnavailable",
    "InputQuality",
    "ModelGateway",
    "ModelHealth",
    "check_settings",
    "input_quality",
    "metric_name",
]
