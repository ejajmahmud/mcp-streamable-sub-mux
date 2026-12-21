"""CLI entrypoint for mcp-streamable-sub-mux."""
import argparse
import json
import sys
from pathlib import Path
from typing import Any, Dict, List, Optional

from .core import StreamableSubMux, SubMuxError, parse_sse_frames


def _run_demo() -> Dict[str, Any]:
    mux = StreamableSubMux(buffer_size=32)
    s1, _ = mux.open_stream(["toolsListChanged", "resourcesListChanged"], stream_id="demo-stream-1")
    mux.publish("toolsListChanged", {"added": ["forecast_demand"]})
    mux.publish("resourcesListChanged", {"updated": ["catalog://v2"]})
    frames = mux.poll_stream(s1.stream_id)
    keepalive = mux.keepalive_frame("heartbeat")

    s2, replayed = mux.open_stream(["toolsListChanged"], last_event_id=0, stream_id="demo-reconnect")
    return {
        "demo": True,
        "frames_count": len(frames),
        "parsed_frames": parse_sse_frames("".join(frames) + keepalive),
        "replayed_for_tools_only": [e.to_dict() for e in replayed],
        "snapshot": mux.snapshot().to_dict(),
    }


def main(argv: Optional[List[str]] = None) -> int:
    parser = argparse.ArgumentParser(
        prog="mcp-streamable-sub-mux",
        description="Multiplex MCP subscriptions/listen POST-response SSE notification streams.",
    )
    parser.add_argument("--demo", action="store_true", help="Run built-in SSE multiplexing & replay demo")
    parser.add_argument("--input", type=str, help="Path to JSON file with topics, last_event_id, and events list")
    args = parser.parse_args(argv)

    if args.demo:
        print(json.dumps(_run_demo(), indent=2))
        return 0

    if not args.input:
        parser.error("Provide --input <file.json> or --demo")

    try:
        spec = json.loads(Path(args.input).read_text(encoding="utf-8"))
        mux = StreamableSubMux(buffer_size=int(spec.get("buffer_size", 64)))
        for ev in spec.get("events", []):
            mux.publish(ev["topic"], ev.get("params") or {})
        state, replayed = mux.open_stream(
            topics=spec["topics"],
            last_event_id=spec.get("last_event_id"),
        )
        frames = [e.to_sse_frame() for e in replayed]
        frames.extend(mux.poll_stream(state.stream_id, include_keepalive_when_empty=not frames))
        out = {
            "stream": state.to_dict(),
            "sse_frames": frames,
            "parsed": parse_sse_frames("".join(frames)),
            "snapshot": mux.snapshot().to_dict(),
        }
        print(json.dumps(out, indent=2))
    except (OSError, KeyError, TypeError, json.JSONDecodeError, SubMuxError) as exc:
        print(json.dumps({"error": str(exc)}, indent=2), file=sys.stderr)
        return 1
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
