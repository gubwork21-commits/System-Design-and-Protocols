"""Account business logic."""

from __future__ import annotations

from sqlalchemy import select
from sqlalchemy.ext.asyncio import AsyncSession

from api.models.account import AccountCreate
from db.models import Account
from shared.exceptions import AccountNotFoundError


class AccountService:
    async def create_account(self, db: AsyncSession, data: AccountCreate) -> Account:
        account = Account(
            owner_id=data.owner_id,
            currency=data.currency,
            balance=float(data.initial_balance),
            status="active",
            version=0,
        )
        db.add(account)
        await db.commit()
        await db.refresh(account)
        return account

    async def get_account(self, db: AsyncSession, account_id: str) -> Account:
        account = await db.get(Account, account_id)
        if account is None:
            raise AccountNotFoundError(f"account {account_id} not found")
        return account

    async def account_exists(self, db: AsyncSession, account_id: str) -> bool:
        result = await db.execute(select(Account.id).where(Account.id == account_id))
        return result.first() is not None
