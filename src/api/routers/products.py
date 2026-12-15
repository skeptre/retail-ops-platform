from fastapi import APIRouter, HTTPException, Path
from sqlalchemy import text

from src.db.connection import API_TIMEOUT_S, get_engine

router = APIRouter()

# Stock codes are stored upper case, and the longest real one is a few characters.
NAMES_SQL = """
    SELECT name, valid_from, valid_to, valid_to IS NULL AS is_current
    FROM silver.product_names
    WHERE stock_code = upper(:stock_code)
    ORDER BY valid_from
"""


@router.get('/{stock_code}/names')
def product_names(
    # A NUL character cannot be sent to PostgreSQL text, and the stored codes are at most 20 characters.
    stock_code: str = Path(min_length=1, max_length=20, pattern=r'^[^\x00]*$'),
):
    """Every name the product has had, oldest first. The current one has is_current true."""
    engine = get_engine(API_TIMEOUT_S)
    with engine.connect() as conn:
        rows = conn.execute(text(NAMES_SQL), {'stock_code': stock_code.strip()}).fetchall()
    if not rows:
        raise HTTPException(status_code=404, detail='Unknown stock code')
    return [dict(row._mapping) for row in rows]
