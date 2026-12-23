import asyncio

import httpx
import pytest

from analytics_service.stores import ClickHouseEventSink


@pytest.mark.parametrize("count", [None, -1, True, "1.2"])
def test_rejects_invalid_counts(count: object) -> None:
    async def exercise() -> None:
        transport = httpx.MockTransport(
            lambda _: httpx.Response(200, json={"event_type": "booking", "count": count})
        )
        async with httpx.AsyncClient(base_url="http://db.test", transport=transport) as client:
            with pytest.raises(ValueError):
                await ClickHouseEventSink(client).counts()

    asyncio.run(exercise())
