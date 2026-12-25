"""JWT authentication, password hashing, and role-based access control."""

from dataclasses import dataclass
import hashlib
import hmac
import secrets
import time
from typing import Callable

from fastapi import Depends, Header
import jwt

from app.config import get_settings
from app.errors import AppError

VALID_ROLES = ("customer", "restaurant", "rider", "admin")


@dataclass(frozen=True)
class CurrentUser:
    id: str
    role: str
    name: str = ""


def hash_password(password: str) -> str:
    salt = secrets.token_hex(16)
    digest = hashlib.pbkdf2_hmac("sha256", password.encode("utf-8"), salt.encode("utf-8"), 100_000)
    return f"{salt}${digest.hex()}"


def verify_password(password: str, stored_hash: str) -> bool:
    try:
        salt, hex_digest = stored_hash.split("$", 1)
    except ValueError:
        return False
    digest = hashlib.pbkdf2_hmac("sha256", password.encode("utf-8"), salt.encode("utf-8"), 100_000)
    return hmac.compare_digest(digest.hex(), hex_digest)


def create_access_token(user_id: str, role: str, name: str = "") -> str:
    settings = get_settings()
    now = int(time.time())
    payload = {
        "sub": user_id,
        "role": role,
        "name": name,
        "iat": now,
        "exp": now + settings.jwt_expire_minutes * 60,
    }
    return jwt.encode(payload, settings.jwt_secret, algorithm=settings.jwt_algorithm)


def decode_access_token(token: str) -> CurrentUser:
    settings = get_settings()
    try:
        payload = jwt.decode(token, settings.jwt_secret, algorithms=[settings.jwt_algorithm])
    except jwt.ExpiredSignatureError:
        raise AppError("TOKEN_EXPIRED", "Authentication token has expired", status_code=401)
    except jwt.InvalidTokenError:
        raise AppError("INVALID_TOKEN", "Invalid authentication token", status_code=401)

    user_id = payload.get("sub")
    role = payload.get("role")
    if not user_id or role not in VALID_ROLES:
        raise AppError("INVALID_TOKEN", "Token payload missing required claims", status_code=401)
    return CurrentUser(id=str(user_id), role=str(role), name=str(payload.get("name", "")))


async def get_current_user(authorization: str | None = Header(default=None)) -> CurrentUser:
    if not authorization or not authorization.lower().startswith("bearer "):
        raise AppError("UNAUTHORIZED", "Missing or invalid Authorization header", status_code=401)
    token = authorization.split(" ", 1)[1].strip()
    if not token:
        raise AppError("UNAUTHORIZED", "Empty bearer token", status_code=401)
    return decode_access_token(token)


def require_roles(*roles: str) -> Callable:
    async def _dependency(user: CurrentUser = Depends(get_current_user)) -> CurrentUser:
        if user.role not in roles:
            raise AppError(
                "FORBIDDEN",
                f"Role '{user.role}' is not permitted to perform this action",
                status_code=403,
            )
        return user

    return _dependency
