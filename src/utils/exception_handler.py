"""
Custom HTTP exception.

Usage:
    from src.utils.exception_handler import CustomException
    raise CustomException(msg="Something went wrong", code=400)
"""
from fastapi.exceptions import HTTPException


class CustomException(HTTPException):
    def __init__(self, msg: str, code=400):
        super().__init__(status_code=code, detail=msg)
        self.msg = msg
        self.status_code = code

    def __str__(self):
        return f"{self.status_code}: {self.msg}"
