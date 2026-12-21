# MCP Streamable Sub Mux ⚡

<p align="center">
  <img src="assets/architecture.svg" alt="MCP Streamable Sub Mux Architecture" width="100%">
</p>

<p align="center">
  <a href="https://github.com/ejajmahmud/mcp-streamable-sub-mux/releases"><img src="https://img.shields.io/github/v/release/ejajmahmud/mcp-streamable-sub-mux?color=blue&label=version" alt="GitHub release"></a>
  <a href="LICENSE"><img src="https://img.shields.io/badge/License-MIT-blue.svg" alt="License: MIT"></a>
  <a href="https://www.python.org/"><img src="https://img.shields.io/badge/python-3.9+-3776AB.svg?style=flat&logo=python&logoColor=white" alt="Python 3.9+"></a>
  <a href="https://github.com/ejajmahmud/mcp-streamable-sub-mux/actions"><img src="https://img.shields.io/badge/tests-passing-brightgreen.svg" alt="Tests"></a>
</p>

**MCP Streamable Sub Mux** is a production-ready developer tool and connector: Multiplexes and tracks subscriptions/listen POST-response SSE streams for listChanged notifications with monotonic IDs and replay buffers.

---

## 🚀 Problem Statement

Stateless MCP 2026-07-28 replaces persistent WebSocket/GET streams with POST-response subscriptions/listen SSE streams; without monotonic event IDs, bounded replay buffers, and topic filtering, reconnects drop toolsListChanged and resourcesListChanged events.

---

## ⚡ Architecture Flow

```mermaid
flowchart LR
    Sub["POST subscriptions/listen"] --> Reg["Stream Registry"]
    Pub["Tool / Resource Change"] --> Seq["Monotonic Event Sequencer"]
    Seq --> Buf["Bounded Replay Ring Buffer"]
    Buf --> Reg
    Reg --> Enc["SSE Frame + Keepalive Encoder"]
    Enc --> Client["Stateless Client Reconnect"]
```

---

## 📊 Performance Benchmarks

| Metric | Unbuffered SSE Pipe | Global Broadcast Queue | MCP Streamable Sub Mux | Improvement |
|---|---|---|---|---|
| Reconnect Event Loss | 100% lost on drop | Unfiltered flood | Replay from Last-Event-ID | **Zero missed updates** |
| Topic Filtering | Client-side drop | Partial | Server-side per stream | **Lower wire bandwidth** |
| Idle Proxy Keepalive | Drops at 60s | Ad-hoc newlines | Standard SSE comment frame | **Stable NAT traversal** |

---

## 🛠️ Installation & Quickstart

```bash
pip install mcp_streamable_sub_mux
```

### Python API

```python
from mcp_streamable_sub_mux import StreamableSubMux, parse_sse_frames

mux = StreamableSubMux(buffer_size=100)
stream, missed = mux.open_stream(["toolsListChanged", "resourcesListChanged"])
mux.publish("toolsListChanged", {"reason": "plugin_loaded", "count": 12})
mux.publish("resourcesListChanged", {"uri": "docs://index"})
frames = mux.poll_stream(stream.stream_id)
parsed = parse_sse_frames("".join(frames))
print(len(frames), parsed[0]["id"], parsed[0]["data"]["method"])
```

### CLI Usage

```bash
mcp-streamable-sub-mux --help
```

---

## 📄 License

MIT License © 2026 Ejaj Mahmud
