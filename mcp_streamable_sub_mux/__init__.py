"""MCP Streamable Sub Mux for POST-response SSE subscription multiplexing."""
from .core import (
    TOPIC_METHOD_MAP,
    MuxStreamState,
    SseEvent,
    StreamableSubMux,
    SubMuxError,
    SubMuxSnapshot,
    parse_sse_frames,
)

__version__ = "0.1.0"
__all__ = [
    "TOPIC_METHOD_MAP",
    "MuxStreamState",
    "SseEvent",
    "StreamableSubMux",
    "SubMuxError",
    "SubMuxSnapshot",
    "parse_sse_frames",
]
