"""
FastAPI application — entry point.

Run:
    uvicorn app.main:app --reload --port 8000
"""
from __future__ import annotations

import logging

from dotenv import load_dotenv
from fastapi import FastAPI
from fastapi.middleware.cors import CORSMiddleware

load_dotenv(override=True)

from pipeline.db import init_pool, close_pool
from app.routes import auth, personal, google_drive

logging.basicConfig(level=logging.INFO)

app = FastAPI(
    title="Data Ingestion API",
    description="Personal OneDrive ACL-aware document ingestion + semantic search",
    version="1.0.0",
)

app.add_middleware(
    CORSMiddleware,
    allow_origins=["*"],
    allow_methods=["*"],
    allow_headers=["*"],
)

# ---------------------------------------------------------------------------
# DB lifecycle
# ---------------------------------------------------------------------------

@app.on_event("startup")
async def startup():
    await init_pool()

@app.on_event("shutdown")
async def shutdown():
    await close_pool()

# ---------------------------------------------------------------------------
# Routers
# ---------------------------------------------------------------------------

app.include_router(auth.router,          prefix="/auth",  tags=["Auth"])
app.include_router(personal.router,      prefix="/users", tags=["Users"])
app.include_router(google_drive.router,  prefix="/users", tags=["Google Drive"])


@app.get("/health", tags=["Health"])
async def health():
    return {"status": "ok"}
