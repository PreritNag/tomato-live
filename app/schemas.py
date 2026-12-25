"""Pydantic request and response schemas."""

from typing import Any, Literal
from pydantic import BaseModel, Field, model_validator


OrderStatus = Literal["PLACED", "ACCEPTED", "READY", "PICKED_UP", "DELIVERED", "CANCELLED"]
UserRole = Literal["customer", "restaurant", "rider", "admin"]


class LatLng(BaseModel):
    lat: float = Field(..., ge=-90.0, le=90.0)
    lng: float = Field(..., ge=-180.0, le=180.0)


class RegisterRequest(BaseModel):
    name: str = Field(..., min_length=1, max_length=120)
    email: str = Field(..., min_length=3, max_length=200)
    password: str = Field(..., min_length=6, max_length=128)
    role: UserRole
    lat: float | None = Field(default=None, ge=-90.0, le=90.0)
    lng: float | None = Field(default=None, ge=-180.0, le=180.0)
    capacity: int = Field(default=2, ge=1, le=10)


class LoginRequest(BaseModel):
    email: str = Field(..., min_length=3, max_length=200)
    password: str = Field(..., min_length=1, max_length=128)


class AuthResponse(BaseModel):
    id: str
    role: UserRole
    name: str
    token: str


class OrderItem(BaseModel):
    name: str = Field(..., min_length=1, max_length=200)
    quantity: int = Field(default=1, ge=1, le=100)
    price: float = Field(..., ge=0.0)


class CreateOrderRequest(BaseModel):
    restaurant_id: str = Field(..., min_length=1)
    items: list[OrderItem] = Field(default_factory=list)
    total: float | None = Field(default=None, ge=0.0)
    pickup: LatLng | None = None
    dropoff: LatLng | None = None
    dropoff_lat: float | None = Field(default=None, ge=-90.0, le=90.0)
    dropoff_lng: float | None = Field(default=None, ge=-180.0, le=180.0)
    lat: float | None = Field(default=None, ge=-90.0, le=90.0)
    lng: float | None = Field(default=None, ge=-180.0, le=180.0)

    @model_validator(mode="after")
    def validate_total_and_items(self) -> "CreateOrderRequest":
        if self.total is None and not self.items:
            raise ValueError("Either 'total' or non-empty 'items' must be provided")
        return self


class UpdateOrderStatusRequest(BaseModel):
    status: OrderStatus


class OrderResponse(BaseModel):
    id: str
    customer_id: str
    restaurant_id: str
    rider_id: str | None = None
    status: OrderStatus
    payment_status: str
    total: float
    items: list[dict[str, Any]]
    pickup: LatLng
    dropoff: LatLng
    surge_multiplier: float = 1.0
    batch_id: str | None = None
    eta_seconds: int | None = None
    created_at: float
    updated_at: float


class RiderLocationRequest(BaseModel):
    lat: float | None = Field(default=None, ge=-90.0, le=90.0)
    lng: float | None = Field(default=None, ge=-180.0, le=180.0)
    latitude: float | None = Field(default=None, ge=-90.0, le=90.0)
    longitude: float | None = Field(default=None, ge=-180.0, le=180.0)
    heading: float | None = Field(default=None, ge=0.0, le=360.0)
    speed_kmh: float | None = Field(default=None, ge=0.0, le=200.0)

    @model_validator(mode="after")
    def normalize_coords(self) -> "RiderLocationRequest":
        if self.lat is None:
            self.lat = self.latitude
        if self.lng is None:
            self.lng = self.longitude
        if self.lat is None or self.lng is None:
            raise ValueError("Both lat and lng (or latitude and longitude) are required")
        return self


class EvalActorsRequest(BaseModel):
    riders: int = Field(default=1, ge=0, le=500)
    restaurants: int = Field(default=1, ge=0, le=500)
    customers: int = Field(default=1, ge=0, le=500)
    near: LatLng = Field(default_factory=lambda: LatLng(lat=12.9716, lng=77.5946))
    rider_capacity: int = Field(default=2, ge=1, le=10)


class SupportAskRequest(BaseModel):
    order_id: str = Field(..., min_length=1)
    question: str = Field(..., min_length=1, max_length=1000)
