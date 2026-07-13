from typing import Optional
from pydantic import BaseModel, Field


class ProductCreate(BaseModel):
    name: str = Field(..., min_length=1, max_length=255)
    price: float = Field(..., ge=0)
    category: str = Field(..., min_length=1, max_length=100)
    stock: int = Field(..., ge=0)


class ProductUpdate(BaseModel):
    name: str = Field(..., min_length=1, max_length=255)
    price: float = Field(..., ge=0)
    category: str = Field(..., min_length=1, max_length=100)
    stock: int = Field(..., ge=0)


class ProductResponse(BaseModel):
    id: int
    name: str
    price: float
    category: str
    stock: int
    createdAt: str
    updatedAt: str
    deletedAt: Optional[str] = None
