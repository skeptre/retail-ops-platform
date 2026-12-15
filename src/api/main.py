import logging

from fastapi import FastAPI
from fastapi.responses import JSONResponse
from sqlalchemy.exc import SQLAlchemyError

from src.errors import PipelineError, describe_database_error
from src.api.routers import health as health, sales, returns, pipeline, products

logger = logging.getLogger(__name__)

app = FastAPI(
    title='Retail Ops Intelligence API',
    description='Analytics API for the Retail Operations Platform (UCI Online Retail II)',
    version='2.0.0'
)

app.include_router(health.router, tags=['Health'])
app.include_router(sales.router, prefix='/api/v1/sales', tags=['Sales'])
app.include_router(returns.router, prefix='/api/v1/returns', tags=['Returns'])
app.include_router(products.router, prefix='/api/v1/products', tags=['Products'])
app.include_router(pipeline.router, prefix='/api/v1/pipeline', tags=['Pipeline'])



@app.exception_handler(SQLAlchemyError)
@app.exception_handler(PipelineError)
def database_unavailable(request, exc):
    """Any database or connection-setting error becomes a plain 503.

    The original error can name the host, the user or the SQL, so none of it
    is sent to the client. The server log gets the error type and SQLSTATE,
    which is enough to tell "database down" from "table missing".
    """
    detail = str(exc) if isinstance(exc, PipelineError) else describe_database_error(exc)
    logger.error(f'Database unavailable for {request.url.path}: {detail}')
    return JSONResponse(status_code=503, content={'detail': 'Database unavailable'})
