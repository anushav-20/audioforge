"""API-key auth with three roles: read < write < admin."""
import secrets

from fastapi import Depends, Header, HTTPException

from .config import get_settings

LEVEL = {"read": 1, "write": 2, "admin": 3}


class ApiError(HTTPException):
    def __init__(self, status: int, code: str, message: str):
        super().__init__(status_code=status, detail={"code": code, "message": message})


def principal(x_api_key: str | None = Header(default=None)) -> str:
    if not x_api_key:
        raise ApiError(401, "unauthorized", "Missing X-API-Key header")
    for key, role in get_settings().parsed_keys().items():
        if secrets.compare_digest(key, x_api_key):  # constant-time comparison
            return role
    raise ApiError(401, "unauthorized", "Invalid API key")


def require(role: str):
    def dep(current: str = Depends(principal)) -> str:
        if LEVEL.get(current, 0) < LEVEL[role]:
            raise ApiError(403, "forbidden", f"Requires the {role} role")
        return current
    return dep
