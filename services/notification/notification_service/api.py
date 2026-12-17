from __future__ import annotations

from datetime import datetime
from typing import Annotated
from uuid import UUID

from fastapi import APIRouter, Depends, Query
from pydantic import BaseModel
from sqlalchemy import select
from sqlalchemy.ext.asyncio import AsyncSession

from notification_service.handlers import notifications
from opkit.service import get_session

router = APIRouter(tags=["notifications"])
Session = Annotated[AsyncSession, Depends(get_session)]


class NotificationOut(BaseModel):
    id: int
    order_id: UUID
    customer_id: str | None
    channel: str
    template: str
    subject: str
    body: str
    created_at: datetime


@router.get("/notifications", response_model=list[NotificationOut])
async def list_notifications(
    session: Session,
    order_id: UUID | None = None,
    limit: Annotated[int, Query(ge=1, le=200)] = 50,
) -> list[NotificationOut]:
    query = select(notifications).order_by(notifications.c.id.desc()).limit(limit)
    if order_id is not None:
        query = query.where(notifications.c.order_id == order_id)
    return [NotificationOut.model_validate(r._mapping) for r in await session.execute(query)]
