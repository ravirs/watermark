"""Event-time stream processing engine with watermarks and transactional checkpoints (PRD 11)."""
from .engine import Config, Engine, Event, StreamError, window_starts
from .gen import generate
from .oracle import oracle

__all__ = ["Config", "Engine", "Event", "StreamError", "generate", "oracle", "window_starts"]
