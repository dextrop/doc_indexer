from fastapi import APIRouter, Request, Depends
from starlette.responses import JSONResponse

from src.utils.db import get_db
from src.controllers.tenant_controller import TenantController

get_user_router = APIRouter()


@get_user_router.get("/tenant/me")
def get_user(request: Request, db_session=Depends(get_db)):
    tenant_id = request.state.tenant_id   # set by AuthMiddleware
    result = TenantController().get(tenant_id)
    if not result:
        return JSONResponse(status_code=404, content={"status": False, "message": "Tenant not found"})
    return JSONResponse(status_code=200, content={"status": True, "data": result})
