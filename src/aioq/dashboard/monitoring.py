"""Real-time stats, health checks and optional Prometheus metrics."""

from __future__ import annotations

import asyncio
import json
from collections.abc import AsyncGenerator
from typing import Literal

from fastapi import APIRouter, HTTPException, Request
from fastapi.responses import Response, StreamingResponse
from fastapi.templating import Jinja2Templates

from ..app import Aioq
from .helpers import load_snapshot

try:
    from prometheus_client import CONTENT_TYPE_LATEST, generate_latest

    from ..metrics import AioqCollector, make_registry

    _PROMETHEUS_AVAILABLE = True
except ImportError:
    _PROMETHEUS_AVAILABLE = False

#: How often the SSE stream pushes fresh stats.
_SSE_INTERVAL = 2.0


def create_monitoring_router(app: Aioq, templates: Jinja2Templates) -> APIRouter:
    router = APIRouter()

    if _PROMETHEUS_AVAILABLE:
        collector = AioqCollector()
        registry = make_registry(collector)

    @router.get("/sse/stats")
    async def sse_stats(
        request: Request, format: Literal["json", "html"] = "json"
    ) -> StreamingResponse:
        overview = templates.get_template("_overview.html") if format == "html" else None

        async def event_generator() -> AsyncGenerator[str, None]:
            while not await request.is_disconnected():
                snapshot = await load_snapshot(app.broker)
                payload = overview.render(snapshot) if overview else json.dumps(snapshot)
                # SSE requires a data field on each line of a multiline event.
                yield "".join(f"data: {line}\n" for line in payload.splitlines()) + "\n"
                await asyncio.sleep(_SSE_INTERVAL)

        return StreamingResponse(
            event_generator(),
            media_type="text/event-stream",
            headers={"Cache-Control": "no-cache", "X-Accel-Buffering": "no"},
        )

    @router.get("/healthz")
    async def healthz():
        """Liveness probe: confirms the dashboard can reach the broker."""
        try:
            await app.broker.queue_stats()
        except Exception as exc:
            raise HTTPException(status_code=503, detail=f"Broker unreachable: {exc}") from exc
        return {"status": "ok"}

    @router.get("/metrics")
    async def metrics_endpoint():
        if not _PROMETHEUS_AVAILABLE:
            raise HTTPException(status_code=501, detail="prometheus-client not installed")

        await collector.update(app.broker)
        output = generate_latest(registry)
        return Response(content=output, media_type=CONTENT_TYPE_LATEST)

    return router
