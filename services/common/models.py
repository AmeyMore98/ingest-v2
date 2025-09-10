"""Pydantic models for data structures."""

from datetime import datetime
from typing import Dict, List, Optional

from pydantic import BaseModel


class ContextEvent(BaseModel):
    """Represents a single context event from a user."""

    user_id: str
    context: Dict  # ~8 bytes JSON
    ts: int  # epoch ms
    offset: Optional[int] = None  # filled by consumer


class BatchEnvelope(BaseModel):
    """Represents a batch of context events for a user."""

    batch_id: str
    user_id: str
    events: List[ContextEvent]
    window: Dict  # {"start_ts": int, "end_ts": int}


class UserStateRecord(BaseModel):
    """Represents the consolidated state of a user."""

    user_id: str
    state: Dict
    version: int = 0
    last_batch_id: str
    updated_at: datetime
