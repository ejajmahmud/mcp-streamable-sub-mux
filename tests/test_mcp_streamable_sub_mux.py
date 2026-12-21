"""Unit tests for mcp-streamable-sub-mux."""
import io
import json
import tempfile
import unittest
from contextlib import redirect_stdout
from pathlib import Path

from mcp_streamable_sub_mux import (
    StreamableSubMux,
    SubMuxError,
    parse_sse_frames,
)
from mcp_streamable_sub_mux.cli import main as cli_main


class _Clock:
    def __init__(self, t: float = 100.0) -> None:
        self.t = t

    def __call__(self) -> float:
        return self.t


class TestMcpStreamableSubMux(unittest.TestCase):
    def test_topic_filtering_and_monotonic_ids(self) -> None:
        mux = StreamableSubMux(buffer_size=16)
        s_tools, _ = mux.open_stream(["toolsListChanged"])
        ev1 = mux.publish("toolsListChanged", {"name": "a"})
        ev2 = mux.publish("resourcesListChanged", {"uri": "mem://x"})
        ev3 = mux.publish("toolsListChanged", {"name": "b"})
        self.assertEqual((ev1.event_id, ev2.event_id, ev3.event_id), (1, 2, 3))

        frames = mux.poll_stream(s_tools.stream_id)
        parsed = parse_sse_frames("".join(frames))
        self.assertEqual(len(parsed), 2)
        self.assertEqual([p["id"] for p in parsed], [1, 3])
        self.assertEqual(parsed[0]["data"]["method"], "notifications/tools/list_changed")

    def test_replay_from_last_event_id(self) -> None:
        mux = StreamableSubMux(buffer_size=10)
        mux.publish("toolsListChanged", {"v": 1})
        mux.publish("resourcesListChanged", {"v": 2})
        mux.publish("toolsListChanged", {"v": 3})

        state, replayed = mux.open_stream(["toolsListChanged", "resourcesListChanged"], last_event_id=1)
        self.assertEqual([e.event_id for e in replayed], [2, 3])
        self.assertEqual(state.last_delivered_id, 3)

    def test_evicted_cursor_raises_submux_error(self) -> None:
        mux = StreamableSubMux(buffer_size=2)
        mux.publish("toolsListChanged", {"v": 1})
        mux.publish("toolsListChanged", {"v": 2})
        mux.publish("toolsListChanged", {"v": 3})
        with self.assertRaises(SubMuxError):
            mux.open_stream(["toolsListChanged"], last_event_id=0)

    def test_keepalive_and_stream_expiration(self) -> None:
        clock = _Clock(10.0)
        mux = StreamableSubMux(default_ttl_seconds=30, clock=clock)
        s, _ = mux.open_stream(["resourcesListChanged"])
        empty_poll = mux.poll_stream(s.stream_id, include_keepalive_when_empty=True)
        parsed = parse_sse_frames("".join(empty_poll))
        self.assertEqual(parsed[0]["event"], "keepalive")

        clock.t = 45.0
        with self.assertRaises(SubMuxError):
            mux.poll_stream(s.stream_id)

    def test_invalid_topic_or_closed_stream_errors(self) -> None:
        mux = StreamableSubMux()
        with self.assertRaises(SubMuxError):
            mux.open_stream(["unknownTopic"])
        s, _ = mux.open_stream(["toolsListChanged"])
        mux.close_stream(s.stream_id)
        with self.assertRaises(SubMuxError):
            mux.poll_stream(s.stream_id)

    def test_cli_demo_and_input(self) -> None:
        buf = io.StringIO()
        with redirect_stdout(buf):
            rc = cli_main(["--demo"])
        self.assertEqual(rc, 0)
        out = json.loads(buf.getvalue())
        self.assertTrue(out["demo"])
        self.assertEqual(out["frames_count"], 2)

        with tempfile.TemporaryDirectory() as tmp:
            p = Path(tmp) / "mux.json"
            p.write_text(
                json.dumps(
                    {
                        "topics": ["toolsListChanged"],
                        "last_event_id": 0,
                        "events": [{"topic": "toolsListChanged", "params": {"ok": True}}],
                    }
                ),
                encoding="utf-8",
            )
            buf2 = io.StringIO()
            with redirect_stdout(buf2):
                rc2 = cli_main(["--input", str(p)])
            self.assertEqual(rc2, 0)
            self.assertEqual(len(json.loads(buf2.getvalue())["parsed"]), 1)


if __name__ == "__main__":
    unittest.main()
