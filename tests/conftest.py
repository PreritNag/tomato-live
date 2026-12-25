"""Pytest fixtures for Tomato Live integration tests."""

import hashlib
import hmac
import json
import time
import pytest_asyncio
from httpx import ASGITransport, AsyncClient

from app.config import get_settings
from app.main import create_app


@pytest_asyncio.fixture
async def client(tmp_path):
    db_file = str(tmp_path / "test_tomato.db")
    app = create_app(db_path=db_file)
    async with app.router.lifespan_context(app):
        transport = ASGITransport(app=app)
        async with AsyncClient(transport=transport, base_url="http://test") as ac:
            yield ac, app


def sign_webhook(payload: dict, secret: str | None = None, ts: int | None = None) -> tuple[bytes, dict[str, str]]:
    resolved_secret = secret or get_settings().webhook_secret
    timestamp = ts if ts is not None else int(time.time())
    raw_body = json.dumps(payload).encode("utf-8")
    signed = f"{timestamp}.{raw_body.decode('utf-8')}"
    sig = hmac.new(resolved_secret.encode("utf-8"), signed.encode("utf-8"), hashlib.sha256).hexdigest()
    return raw_body, {
        "Content-Type": "application/json",
        "X-Signature": f"t={timestamp},v1={sig}",
    }
