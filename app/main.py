"""FastAPI application entrypoint for Tomato Live."""

from contextlib import asynccontextmanager
from fastapi import FastAPI

from app.config import get_settings
from app.db import Database
from app.dispatch import DispatchEngine
from app.errors import register_exception_handlers
from app.geo import GeoLocationStore
from app.middleware import RateLimitMiddleware
from app.realtime import TrackingHub
from app.routers import auth, eval as eval_router, orders, payments, riders, support


def create_app(db_path: str | None = None) -> FastAPI:
    settings = get_settings()
    resolved_db_path = db_path or settings.db_path

    @asynccontextmanager
    async def lifespan(app: FastAPI):
        db = Database(resolved_db_path)
        await db.connect()
        geo_store = GeoLocationStore(offline_seconds=settings.rider_offline_seconds)
        tracking_hub = TrackingHub()
        dispatch_engine = DispatchEngine(db=db, geo_store=geo_store, tracking_hub=tracking_hub)

        app.state.db = db
        app.state.geo_store = geo_store
        app.state.tracking_hub = tracking_hub
        app.state.dispatch_engine = dispatch_engine

        await dispatch_engine.start()
        try:
            yield
        finally:
            await dispatch_engine.stop()
            await db.close()

    app = FastAPI(
        title="Tomato Live API",
        description="Real-time food delivery order dispatch, high-frequency rider location ingestion, and live tracking backend.",
        version="1.0.0",
        docs_url="/docs",
        redoc_url="/redoc",
        openapi_url="/openapi.json",
        lifespan=lifespan,
    )

    register_exception_handlers(app)
    app.add_middleware(RateLimitMiddleware)

    app.include_router(auth.router)
    app.include_router(orders.router)
    app.include_router(riders.router)
    app.include_router(payments.router)
    app.include_router(eval_router.router)
    app.include_router(support.router)

    @app.get("/", tags=["system"])
    async def root() -> dict[str, str]:
        return {
            "service": "Tomato Live",
            "status": "ok",
            "docs": "/docs",
            "health": "/health",
        }

    @app.get("/health", tags=["system"])
    async def health() -> dict[str, object]:
        return {
            "status": "ok",
            "online_riders": app.state.geo_store.count_online(),
            "dispatch_queue_depth": app.state.dispatch_engine.queue.qsize(),
        }

    return app


app = create_app()
