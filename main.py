import uvicorn
from fastapi import FastAPI, Request
from sqlalchemy import text
from starlette.middleware.cors import CORSMiddleware
from starlette.responses import JSONResponse

from src.dependencies import lifespan
from src.middleware.auth_middleware import AuthMiddleware
from src.views.login_view import login_router
from src.views.register_view import register_router
from src.views.get_user_view import get_user_router
from src.views.document_view import document_router

app = FastAPI(lifespan=lifespan)

app.add_middleware(
    CORSMiddleware,
    allow_origins=["*"],
    allow_credentials=True,
    allow_methods=["*"],
    allow_headers=["*"],
)
app.add_middleware(AuthMiddleware)

app.include_router(login_router)
app.include_router(register_router)
app.include_router(get_user_router)
app.include_router(document_router)


@app.get("/health/")
async def health_check(request: Request):
    """
    Health check endpoint — reports status of all dependent services.
    Returns 200 if all services are healthy, 207 if any are degraded.
    """
    services = {}
    overall  = "ok"

    # Elasticsearch
    try:
        await request.app.state.es.ping()
        services["elasticsearch"] = "ok"
    except Exception:
        services["elasticsearch"] = "down"
        overall = "degraded"

    # Redis
    try:
        await request.app.state.redis.ping()
        services["redis"] = "ok"
    except Exception:
        services["redis"] = "down"
        overall = "degraded"

    # RabbitMQ
    try:
        services["rabbitmq"] = "down" if request.app.state.mq_conn.is_closed else "ok"
        if services["rabbitmq"] == "down":
            overall = "degraded"
    except Exception:
        services["rabbitmq"] = "down"
        overall = "degraded"

    # PostgreSQL (sync check via db.py)
    try:
        from src.utils.db import create_session_local
        db = create_session_local()
        db.execute(text("SELECT 1"))
        db.close()
        services["postgres"] = "ok"
    except Exception:
        services["postgres"] = "down"
        overall = "degraded"

    status_code = 200 if overall == "ok" else 207
    return JSONResponse(
        status_code=status_code,
        content={"status": overall, "services": services},
    )


def run_server():
    uvicorn.run("main:app", host="0.0.0.0", port=8080)


if __name__ == "__main__":
    run_server()
