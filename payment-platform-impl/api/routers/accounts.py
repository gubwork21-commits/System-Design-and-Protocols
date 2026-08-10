"""Account endpoints: create and retrieve accounts."""

from __future__ import annotations

from fastapi import APIRouter, Depends
from sqlalchemy.ext.asyncio import AsyncSession

from api.models.account import AccountCreate, AccountResponse
from api.services.account_service import AccountService
from db.connection import get_session

router = APIRouter(prefix="/accounts", tags=["accounts"])
service = AccountService()


@router.post("", response_model=AccountResponse, status_code=201)
async def create_account(data: AccountCreate, db: AsyncSession = Depends(get_session)) -> AccountResponse:
    account = await service.create_account(db, data)
    return AccountResponse.model_validate(account)


@router.get("/{account_id}", response_model=AccountResponse, status_code=200)
async def get_account(account_id: str, db: AsyncSession = Depends(get_session)) -> AccountResponse:
    account = await service.get_account(db, account_id)
    return AccountResponse.model_validate(account)
