"""Bridge an MCP server's tools to OpenAI function tools.

Tool names are not hard-coded: whatever the server lists (optionally narrowed with ``allow``) is
offered to the model under a ``mcp_`` prefix.
"""
from __future__ import annotations

import fnmatch
import json
import re
from contextlib import asynccontextmanager
from typing import Any, AsyncIterator, Dict, List, Optional, Sequence

import mcp

PREFIX = "mcp_"


def _bearer(token: str):
    import httpx2  # installed with mcp

    class BearerAuth(httpx2.Auth):
        def auth_flow(self, request):
            request.headers["Authorization"] = f"Bearer {token}"
            yield request

    return BearerAuth()


def _openai_name(name: str) -> str:
    return (PREFIX + re.sub(r"[^A-Za-z0-9_-]", "_", name))[:64]


class MCPTools:
    def __init__(self, client: "mcp.Client", allow: Sequence[str] = ("*",), result_limit: int = 20000):
        self.client, self.allow, self.result_limit = client, list(allow), result_limit
        self.specs: List[Dict[str, Any]] = []
        self._names: Dict[str, str] = {}      # openai name -> MCP name

    @classmethod
    @asynccontextmanager
    async def connect(cls, target: Any, token: Optional[str] = None, **kw) -> AsyncIterator["MCPTools"]:
        """``target`` is the server URL (streamable HTTP), or an in-process server in tests."""
        opts = {"auth": _bearer(token)} if token else {}
        async with mcp.Client(target, **opts) as client:
            tools = cls(client, **kw)
            await tools.load()
            yield tools

    async def load(self) -> None:
        cursor = None
        while True:
            page = await self.client.list_tools(cursor=cursor)
            for t in page.tools:
                if not any(fnmatch.fnmatch(t.name, p) for p in self.allow):
                    continue
                name = _openai_name(t.name)
                self._names[name] = t.name
                self.specs.append({"type": "function", "function": {
                    "name": name,
                    "description": (t.description or t.title or t.name)[:1024],
                    "parameters": t.input_schema or {"type": "object", "properties": {}},
                }})
            cursor = page.next_cursor
            if not cursor:
                break

    def handles(self, name: str) -> bool:
        return name in self._names

    async def call(self, name: str, args: Dict[str, Any]) -> str:
        res = await self.client.call_tool(self._names[name], args)
        structured = res.structured_content
        if structured is not None and not res.is_error:
            # servers wrap non-object results as {"result": ...}; a list would otherwise arrive as
            # one text block per element
            if isinstance(structured, dict) and set(structured) == {"result"}:
                structured = structured["result"]
            text = json.dumps(structured, ensure_ascii=False, default=str)
        else:
            text = "\n".join(c.text for c in res.content if getattr(c, "text", None) is not None)
        text = text or "(empty result)"
        if res.is_error:
            text = "ERROR: " + text
        if len(text) > self.result_limit:
            text = text[:self.result_limit] + f"\n... (truncated at {self.result_limit} characters)"
        return text
