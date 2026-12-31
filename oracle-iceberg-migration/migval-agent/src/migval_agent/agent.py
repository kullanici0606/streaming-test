"""Tool-calling loop on an OpenAI-compatible chat completions endpoint."""
from __future__ import annotations

import asyncio
import datetime as dt
import json
import logging
from pathlib import Path
from typing import Any, Dict, List, Optional

from .local_tools import ToolSpec
from .mcp_tools import MCPTools

log = logging.getLogger(__name__)


class Agent:
    def __init__(self, client: Any, model: str, system: str, local: List[ToolSpec], mcp_tools: Optional[MCPTools],
                 max_turns: int = 60, log_path: Optional[Path] = None, temperature: Optional[float] = None):
        self.client, self.model, self.system = client, model, system
        self.local = {t.name: t for t in local}
        self.mcp = mcp_tools
        self.max_turns, self.temperature = max_turns, temperature
        self.log_path = log_path
        self.messages: List[Dict[str, Any]] = []

    @property
    def tool_specs(self) -> List[Dict[str, Any]]:
        return [t.openai() for t in self.local.values()] + (self.mcp.specs if self.mcp else [])

    def _log(self, kind: str, data: Any) -> None:
        if self.log_path:
            self.log_path.parent.mkdir(parents=True, exist_ok=True)
            with self.log_path.open("a", encoding="utf-8") as fh:
                fh.write(json.dumps({"ts": dt.datetime.now().isoformat(timespec="seconds"), "kind": kind,
                                     "data": data}, ensure_ascii=False, default=str) + "\n")

    async def _call_tool(self, name: str, raw_args: str) -> str:
        try:
            args = json.loads(raw_args or "{}")
            if not isinstance(args, dict):
                raise ValueError("arguments must be a JSON object")
        except ValueError as exc:
            return json.dumps({"ok": False, "errors": [f"invalid JSON arguments: {exc}"]})
        try:
            if name in self.local:
                # local tools may block (input(), subprocess): keep the event loop free
                result = await asyncio.to_thread(self.local[name].fn, args)
                return json.dumps(result, ensure_ascii=False, default=str)
            if self.mcp and self.mcp.handles(name):
                return await self.mcp.call(name, args)
            return json.dumps({"ok": False, "errors": [f"unknown tool {name!r}"]})
        except Exception as exc:  # report to the model instead of crashing the run
            log.exception("tool %s failed", name)
            return json.dumps({"ok": False, "errors": [f"{type(exc).__name__}: {exc}"]})

    async def run(self, task: str) -> str:
        self.messages = [{"role": "system", "content": self.system}, {"role": "user", "content": task}]
        self._log("task", task)
        for turn in range(self.max_turns):
            kw = {"temperature": self.temperature} if self.temperature is not None else {}
            resp = await self.client.chat.completions.create(
                model=self.model, messages=self.messages, tools=self.tool_specs, tool_choice="auto", **kw)
            msg = resp.choices[0].message
            entry: Dict[str, Any] = {"role": "assistant", "content": msg.content or ""}
            if msg.tool_calls:
                entry["tool_calls"] = [{"id": tc.id, "type": "function",
                                        "function": {"name": tc.function.name, "arguments": tc.function.arguments}}
                                       for tc in msg.tool_calls]
            self.messages.append(entry)
            self._log("assistant", entry)
            if not msg.tool_calls:
                return msg.content or ""
            for tc in msg.tool_calls:
                log.info("turn %d: %s %s", turn + 1, tc.function.name, (tc.function.arguments or "")[:200])
                result = await self._call_tool(tc.function.name, tc.function.arguments)
                self.messages.append({"role": "tool", "tool_call_id": tc.id, "content": result})
                self._log("tool", {"name": tc.function.name, "args": tc.function.arguments, "result": result})
        return f"Stopped after {self.max_turns} turns without a final answer (see the transcript log)."
