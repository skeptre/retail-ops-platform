from fastapi import FastAPI
from src.api.routers import health as health, sales, returns, pipeline

app = FastAPI(
    title='Retail Ops Intelligence API',
    description='Analytics API for the Retail Operations Platform (UCI Online Retail II)',
    version='2.0.0'
)

app.include_router(health.router, tags=['Health'])
app.include_router(sales.router, prefix='/api/v1/sales', tags=['Sales'])
app.include_router(returns.router, prefix='/api/v1/returns', tags=['Returns'])
app.include_router(pipeline.router, prefix='/api/v1/pipeline', tags=['Pipeline'])
