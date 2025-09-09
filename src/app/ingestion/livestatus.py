from __future__ import annotations
import asyncio
from typing import Any, Dict, List, Tuple

class LivestatusClient:
    """
    Minimal async client for Checkmk Livestatus (TCP).
    Usage:
      client = LivestatusClient("127.0.0.1", 6557)
      rows = await client.query("GET services\nColumns: host_name description state last_state_change acknowledged scheduled_downtime_depth plugin_output\nFilter: state > 0\nOutputFormat: json\n")
    """

    def __init__(self, host: str, port: int, timeout: float = 5.0) -> None:
        self.host = host
        self.port = port
        self.timeout = timeout

    async def query(self, payload: str) -> List[Dict[str, Any]]:
        # Livestatus expects messages ending with a blank line
        if not payload.endswith("\n\n"):
            payload = payload.rstrip("\n") + "\n\n"

        reader, writer = await asyncio.wait_for(asyncio.open_connection(self.host, self.port), timeout=self.timeout)
        try:
            writer.write(payload.encode("utf-8"))
            await writer.drain()
            data = await self._read_all(reader)
            # Response is JSON if we requested OutputFormat: json
            import json
            return json.loads(data.decode("utf-8")) if data else []
        finally:
            writer.close()
            try:
                await writer.wait_closed()
            except Exception:
                pass

    async def _read_all(self, reader: asyncio.StreamReader) -> bytes:
        chunks: List[bytes] = []
        while True:
            try:
                part = await asyncio.wait_for(reader.read(8192), timeout=self.timeout)
            except asyncio.TimeoutError:
                break
            if not part:
                break
            chunks.append(part)
        return b"".join(chunks)


def build_services_query() -> str:
    return (
        "GET services\n"
        "Columns: host_name description state last_state_change acknowledged scheduled_downtime_depth plugin_output\n"
        "Filter: state > 0\n"
        "OutputFormat: json\n"
    )

def build_hosts_query() -> str:
    return (
        "GET hosts\n"
        "Columns: host_name state last_state_change acknowledged scheduled_downtime_depth plugin_output\n"
        "Filter: state > 0\n"
        "OutputFormat: json\n"
    )
