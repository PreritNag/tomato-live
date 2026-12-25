"""Authentication and user registration routes."""

import time
import uuid
from fastapi import APIRouter, Depends, Request

from app.auth import CurrentUser, create_access_token, get_current_user, hash_password, verify_password
from app.errors import AppError
from app.schemas import AuthResponse, LoginRequest, RegisterRequest

router = APIRouter(prefix="/api/auth", tags=["auth"])


@router.post("/register", response_model=AuthResponse, status_code=201)
async def register(req: RegisterRequest, request: Request) -> AuthResponse:
    db = request.app.state.db
    existing = await db.fetchone("SELECT id FROM users WHERE email = ?", (req.email.lower(),))
    if existing is not None:
        raise AppError("EMAIL_EXISTS", "An account with this email already exists", status_code=409)

    user_id = f"{req.role[:3]}_{uuid.uuid4().hex[:12]}"
    now = time.time()
    pw_hash = hash_password(req.password)

    async with db.write_tx() as conn:
        await conn.execute(
            """
            INSERT INTO users (id, role, name, email, password_hash, lat, lng, capacity, created_at)
            VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?)
            """,
            (user_id, req.role, req.name, req.email.lower(), pw_hash, req.lat, req.lng, req.capacity, now),
        )

    token = create_access_token(user_id=user_id, role=req.role, name=req.name)
    return AuthResponse(id=user_id, role=req.role, name=req.name, token=token)


@router.post("/login", response_model=AuthResponse)
async def login(req: LoginRequest, request: Request) -> AuthResponse:
    db = request.app.state.db
    user = await db.fetchone("SELECT * FROM users WHERE email = ?", (req.email.lower(),))
    if user is None or not user["password_hash"] or not verify_password(req.password, user["password_hash"]):
        raise AppError("INVALID_CREDENTIALS", "Invalid email or password", status_code=401)

    token = create_access_token(user_id=user["id"], role=user["role"], name=user["name"])
    return AuthResponse(id=user["id"], role=user["role"], name=user["name"], token=token)


@router.get("/me")
async def me(user: CurrentUser = Depends(get_current_user)) -> dict[str, str]:
    return {"id": user.id, "role": user.role, "name": user.name}
