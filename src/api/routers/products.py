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
    # The real codes use only ASCII letters, digits, a space (BANK CHARGES) and an underscore
    # (gift_0001_10). Anything else is refused: upper() turns some other characters, such as the
    # long s, into an ASCII letter, and the stored codes are at most 20 characters.
    stock_code: str = Path(min_length=1, max_length=20, pattern=r'^[A-Za-z0-9_ ]+$'),
):
    """Every name the product has had, oldest first. The current one has is_current true."""
    engine = get_engine(API_TIMEOUT_S)
    with engine.connect() as conn:
        rows = conn.execute(text(NAMES_SQL), {'stock_code': stock_code.strip()}).fetchall()
    if not rows:
        raise HTTPException(status_code=404, detail='No name history for this stock code')
    return [dict(row._mapping) for row in rows]
