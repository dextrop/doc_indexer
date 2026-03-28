from typing import Dict
from fastapi import APIRouter, Request, Depends
from starlette.responses import JSONResponse

from src.utils.db import get_db
from src.controllers.tenant_controller import TenantController

login_router = APIRouter()


@login_router.post("/tenant/login")
def user_login(request: Request, body: Dict, db_session=Depends(get_db)):
    try:
        result = TenantController().login(body)
        return JSONResponse(status_code=200, content={"status": True, "data": result})
    except PermissionError as e:
        return JSONResponse(status_code=401, content={"status": False, "message": str(e)})
    except ValueError as e:
        return JSONResponse(status_code=400, content={"status": False, "message": str(e)})