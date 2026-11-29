from __future__ import annotations

from datetime import datetime
from typing import Any, Optional

from pydantic import BaseModel, Field


class LogEventIn(BaseModel):
    ts: Optional[datetime] = None
    level: str = Field(default="INFO", max_length=16)
    service: str = Field(..., min_length=1, max_length=128)
    message: str = Field(..., min_length=1, max_length=8192)
    fields: dict[str, str] = Field(default_factory=dict)
    trace_id: str = Field(default="", max_length=128)


class IngestBatch(BaseModel):
    events: list[LogEventIn] = Field(..., min_length=1, max_length=1000)


class QueryRequest(BaseModel):
    dsl: str = ""
    start: Optional[datetime] = None
    end: Optional[datetime] = None
    limit: int = Field(default=100, ge=1, le=1000)


class TenantCreate(BaseModel):
    name: str = Field(..., min_length=1, max_length=200)


class AlertRuleIn(BaseModel):
    name: str = Field(..., min_length=1, max_length=200)
    dsl: str = ""
    rule_type: str = Field(default="threshold", pattern="^(threshold|anomaly)$")
    threshold_value: float = Field(default=100.0, gt=0)
    window_minutes: int = Field(default=5, ge=1, le=1440)
    min_count: int = Field(default=10, ge=0)
    channels: dict[str, Any] = Field(default_factory=dict)
    enabled: bool = True
