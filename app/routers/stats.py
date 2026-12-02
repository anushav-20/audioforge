from fastapi import APIRouter, Depends, Query
from sqlalchemy.orm import Session

from .. import datasets as svc
from ..db import get_db
from ..deps import require

router = APIRouter(prefix="/api/v1/stats", tags=["stats"], dependencies=[Depends(require("read"))])


@router.get("/overview")
def overview(db: Session = Depends(get_db)):
    return svc.overview(db)


@router.get("/throughput")
def throughput(minutes: int = Query(default=60, ge=1, le=1440), db: Session = Depends(get_db)):
    return svc.throughput(db, minutes)
