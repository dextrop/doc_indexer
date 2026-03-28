from typing import Dict
from fastapi import APIRouter, Request, Depends
from starlette.responses import JSONResponse

from src.utils.db import get_db
from src.controllers.tenant_controller import TenantController

register_router = APIRouter()


@register_router.post("/tenant/register")
def user_register(request: Request, body: Dict, db_session=Depends(get_db)):
    try:
        result = TenantController().register(body)
        return JSONResponse(status_code=201, content={"status": True, "data": result})
    except ValueError as e:
        return JSONResponse(status_code=409, content={"status": False, "message": str(e)})
