import jwt, os
from jwt import ExpiredSignatureError, InvalidSignatureError, InvalidTokenError
from fastapi import Depends, Request
from src.utils.constants import ALGORITHM
from src.utils.db import get_db
from src.utils.exception_handler import CustomException

MAX_AUTH_HEADER_LEN = 8_192  # prevent header abuse
SECRET_KEY = os.environ.get("SECRET_KEY", "")

def _extract_token(auth_header: str) -> str:
    if not auth_header:
        raise CustomException("Unauthorized access")
    if len(auth_header) > MAX_AUTH_HEADER_LEN:
        raise CustomException("Unauthorized access")

    # Raw token expected, but also accept "Bearer <token>" gracefully
    parts = auth_header.strip().split()
    if len(parts) == 1:
        return parts[0]
    if len(parts) == 2 and parts[0].lower() == "bearer":
        return parts[1]
    raise CustomException("Unauthorized access")

def auth_services(request: Request, db=Depends(get_db)):
    try:
        token = _extract_token(request.headers.get("Authorization"))
        payload = jwt.decode(token, SECRET_KEY, algorithms=[ALGORITHM])
        email: str = payload.get("email", None)

        if not email:
            raise CustomException("Unauthorized access")

    except (ExpiredSignatureError, InvalidSignatureError, InvalidTokenError):
        raise CustomException("Unauthorized access")
    except Exception:
        raise CustomException("Unauthorized access")

    # user = UserController(request, db).get_user_by_email(email)
    # if user is None:
    #     raise CustomException("Unauthorized access")

    # Attach per-request context
    request.state.db_session = db

    return True
