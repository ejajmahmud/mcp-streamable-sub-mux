"""Core SSE subscription multiplexer and replay buffer for MCP subscriptions/listen."""
import copy
import json
import secrets
import time
from collections import deque
from dataclasses import dataclass
from typing import Any, Callable, Deque, Dict, List, Optional, Sequence, Tuple


TOPIC_METHOD_MAP: Dict[str, str] = {
    "toolsListChanged": "notifications/tools/list_changed",
    "resourcesListChanged": "notifications/resources/list_changed",
    "promptsListChanged": "notifications/prompts/list_changed",
    "resourceUpdated": "notifications/resources/updated",
}


class SubMuxError(ValueError):
    """Raised on invalid subscription topics, unknown streams, or evicted replay cursors."""


@dataclass(frozen=True)
class SseEvent:
    """Single multiplexed MCP subscription notification event."""

    event_id: int
    topic: str
    method: str
    params: Dict[str, Any]
    timestamp: float

    def to_jsonrpc(self) -> Dict[str, Any]:
        return {
            "jsonrpc": "2.0",
            "method": self.method,
            "params": copy.deepcopy(self.params),
        }

    def to_sse_frame(self) -> str:
        payload = json.dumps(self.to_jsonrpc(), separators=(",", ":"), sort_keys=True)
        return f"id: {self.event_id}\nevent: message\ndata: {payload}\n\n"

    def to_dict(self) -> Dict[str, Any]:
        return {
            "event_id": self.event_id,
            "topic": self.topic,
            "method": self.method,
            "params": copy.deepcopy(self.params),
            "timestamp": self.timestamp,
        }


@dataclass
class MuxStreamState:
    """Tracked state for an active subscriptions/listen SSE stream."""

    stream_id: str
    topics: Tuple[str, ...]
    last_delivered_id: int
    created_at: float
    expires_at: float
    closed: bool = False

    def to_dict(self) -> Dict[str, Any]:
        return {
            "stream_id": self.stream_id,
            "topics": list(self.topics),
            "last_delivered_id": self.last_delivered_id,
            "created_at": self.created_at,
            "expires_at": self.expires_at,
            "closed": self.closed,
        }


@dataclass(frozen=True)
class SubMuxSnapshot:
    """Point-in-time multiplexer telemetry snapshot."""

    active_streams: int
    buffered_events: int
    latest_event_id: int
    oldest_buffered_id: Optional[int]
    evicted_events: int
    streams: Tuple[Dict[str, Any], ...]

    def to_dict(self) -> Dict[str, Any]:
        return {
            "active_streams": self.active_streams,
            "buffered_events": self.buffered_events,
            "latest_event_id": self.latest_event_id,
            "oldest_buffered_id": self.oldest_buffered_id,
            "evicted_events": self.evicted_events,
            "streams": list(self.streams),
        }


class StreamableSubMux:
    """Multiplexes MCP subscriptions/listen POST-response SSE streams."""

    def __init__(
        self,
        buffer_size: int = 256,
        default_ttl_seconds: int = 300,
        clock: Optional[Callable[[], float]] = None,
    ) -> None:
        if buffer_size <= 0:
            raise SubMuxError("buffer_size must be positive.")
        if default_ttl_seconds <= 0:
            raise SubMuxError("default_ttl_seconds must be positive.")
        self._buffer: Deque[SseEvent] = deque(maxlen=buffer_size)
        self._buffer_size = buffer_size
        self._default_ttl = default_ttl_seconds
        self._clock = clock or time.time
        self._next_event_id = 1
        self._evicted_events = 0
        self._streams: Dict[str, MuxStreamState] = {}

    def _validate_topics(self, topics: Sequence[str]) -> Tuple[str, ...]:
        if not topics:
            raise SubMuxError("At least one subscription topic is required.")
        cleaned: List[str] = []
        for t in topics:
            if t not in TOPIC_METHOD_MAP:
                raise SubMuxError(
                    f"Unsupported subscription topic '{t}'. Valid topics: {sorted(TOPIC_METHOD_MAP)}."
                )
            if t not in cleaned:
                cleaned.append(t)
        return tuple(cleaned)

    def open_stream(
        self,
        topics: Sequence[str],
        last_event_id: Optional[int] = None,
        ttl_seconds: Optional[int] = None,
        stream_id: Optional[str] = None,
    ) -> Tuple[MuxStreamState, List[SseEvent]]:
        """Register a subscriptions/listen stream and replay missed buffered events if requested."""
        valid_topics = self._validate_topics(topics)
        ttl = self._default_ttl if ttl_seconds is None else int(ttl_seconds)
        if ttl <= 0:
            raise SubMuxError("ttl_seconds must be positive.")

        now = float(self._clock())
        sid = stream_id or f"sub_{secrets.token_hex(8)}"
        if sid in self._streams:
            raise SubMuxError(f"Duplicate stream_id '{sid}'.")

        replayed: List[SseEvent] = []
        start_cursor = self._next_event_id - 1

        if last_event_id is not None:
            cursor = int(last_event_id)
            if cursor < 0:
                raise SubMuxError("last_event_id cannot be negative.")
            if cursor > self._next_event_id - 1:
                raise SubMuxError("last_event_id is ahead of latest published event ID.")
            if self._buffer:
                oldest_id = self._buffer[0].event_id
                if cursor < oldest_id - 1:
                    raise SubMuxError(
                        f"Replay cursor {cursor} evicted; oldest available event ID is {oldest_id}."
                    )
            elif self._evicted_events > 0 and cursor < self._next_event_id - 1:
                raise SubMuxError("Replay cursor evicted from empty buffer.")

            for ev in self._buffer:
                if ev.event_id > cursor and ev.topic in valid_topics:
                    replayed.append(ev)
            start_cursor = replayed[-1].event_id if replayed else cursor

        state = MuxStreamState(
            stream_id=sid,
            topics=valid_topics,
            last_delivered_id=start_cursor,
            created_at=now,
            expires_at=now + ttl,
            closed=False,
        )
        self._streams[sid] = state
        return state, replayed

    def publish(self, topic: str, params: Optional[Dict[str, Any]] = None) -> SseEvent:
        """Publish an MCP notification into the monotonic replay buffer."""
        if topic not in TOPIC_METHOD_MAP:
            raise SubMuxError(f"Unsupported topic '{topic}'.")
        if params is not None and not isinstance(params, dict):
            raise SubMuxError("Notification params must be a dict.")

        if len(self._buffer) == self._buffer_size:
            self._evicted_events += 1

        ev = SseEvent(
            event_id=self._next_event_id,
            topic=topic,
            method=TOPIC_METHOD_MAP[topic],
            params=copy.deepcopy(params or {}),
            timestamp=float(self._clock()),
        )
        self._next_event_id += 1
        self._buffer.append(ev)
        return ev

    def poll_stream(self, stream_id: str, include_keepalive_when_empty: bool = False) -> List[str]:
        """Return pending SSE frames for a stream and advance its delivered cursor."""
        state = self._streams.get(stream_id)
        if state is None:
            raise SubMuxError(f"Unknown stream_id '{stream_id}'.")
        if state.closed:
            raise SubMuxError(f"Stream '{stream_id}' is closed.")
        now = float(self._clock())
        if now > state.expires_at:
            state.closed = True
            raise SubMuxError(f"Stream '{stream_id}' expired.")

        frames: List[str] = []
        latest_seen = state.last_delivered_id
        for ev in self._buffer:
            if ev.event_id > state.last_delivered_id and ev.topic in state.topics:
                frames.append(ev.to_sse_frame())
                latest_seen = ev.event_id
        state.last_delivered_id = latest_seen

        if not frames and include_keepalive_when_empty:
            frames.append(self.keepalive_frame())
        return frames

    @staticmethod
    def keepalive_frame(comment: str = "keepalive") -> str:
        """Emit an SSE comment keepalive frame."""
        clean = comment.replace("\n", " ").strip() or "keepalive"
        return f": {clean}\n\n"

    def close_stream(self, stream_id: str) -> None:
        """Close an active stream."""
        state = self._streams.get(stream_id)
        if state is None:
            raise SubMuxError(f"Unknown stream_id '{stream_id}'.")
        state.closed = True

    def snapshot(self) -> SubMuxSnapshot:
        """Return current multiplexer state and buffer metrics."""
        now = float(self._clock())
        active = sum(1 for s in self._streams.values() if not s.closed and now <= s.expires_at)
        oldest = self._buffer[0].event_id if self._buffer else None
        return SubMuxSnapshot(
            active_streams=active,
            buffered_events=len(self._buffer),
            latest_event_id=self._next_event_id - 1,
            oldest_buffered_id=oldest,
            evicted_events=self._evicted_events,
            streams=tuple(s.to_dict() for s in self._streams.values()),
        )


def parse_sse_frames(raw_sse: str) -> List[Dict[str, Any]]:
    """Parse SSE text frames into structured event dicts."""
    if not isinstance(raw_sse, str):
        raise SubMuxError("raw_sse must be a string.")
    events: List[Dict[str, Any]] = []
    blocks = raw_sse.split("\n\n")
    for block in blocks:
        if not block.strip():
            continue
        event_id: Optional[int] = None
        event_name = "message"
        data_lines: List[str] = []
        comments: List[str] = []
        for line in block.splitlines():
            if line.startswith(":"):
                comments.append(line[1:].strip())
            elif line.startswith("id:"):
                raw_id = line[3:].strip()
                event_id = int(raw_id)
            elif line.startswith("event:"):
                event_name = line[6:].strip()
            elif line.startswith("data:"):
                data_lines.append(line[5:].lstrip())
        if data_lines:
            joined = "\n".join(data_lines)
            parsed_data: Any = json.loads(joined)
            events.append({"id": event_id, "event": event_name, "data": parsed_data})
        elif comments:
            events.append({"id": None, "event": "keepalive", "comment": comments[0]})
    return events
