"""PMS HTTP composition root. Tenant selection is a demo convenience, not authentication."""
from pathlib import Path
from fastapi import FastAPI
from fastapi.responses import FileResponse
from fastapi.staticfiles import StaticFiles
from app.features.analytics.routes import router as analytics_router
from app.features.calendar.routes import router as calendar_router
from app.features.health.routes import router as health_router
from app.features.portfolio.routes import router as portfolio_router
from app.features.pricing.routes import router as pricing_router
from app.features.reservations.routes import router as reservations_router
from app.features.pricing.guard import price_matches_current_settings

app = FastAPI(title='PMS demo', version='0.1.0')
app.mount('/static', StaticFiles(directory=Path(__file__).parent / 'static'), name='static')
for router in (health_router, portfolio_router, calendar_router, analytics_router, reservations_router, pricing_router):
    app.include_router(router)


@app.get('/')
def index():
    return FileResponse(Path(__file__).parent / 'static/index.html')


@app.get('/{screen}')
def screen_route(screen: str):
    if screen not in {'home', 'apartments', 'calendar', 'metrics', 'rules', 'assistant', 'explanation'}:
        from fastapi import HTTPException
        raise HTTPException(404, 'Page not found')
    return FileResponse(Path(__file__).parent / 'static/index.html')
