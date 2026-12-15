"""TENSORA API application entry point.

The v3.2.0 routes are temporarily hosted by the compatibility module while
domain services are migrated into independently tested routers.
Run with: uvicorn main:app --host 0.0.0.0 --port 10000
"""
from app.legacy import app

__all__ = ["app"]
