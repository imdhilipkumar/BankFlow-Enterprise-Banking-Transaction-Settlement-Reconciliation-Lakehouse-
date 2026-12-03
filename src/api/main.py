import json
from pathlib import Path

from fastapi import FastAPI, HTTPException


# Project configuration
PROJECT_ROOT = Path(__file__).resolve().parents[2]

DATA_FILE = (
    PROJECT_ROOT
    / "data"
    / "generated"
    / "api"
    / "payment_providers.json"
)


# Initialize FastAPI application
app = FastAPI(
    title="BankFlow Payment Provider API",
    description="Simulated payment provider source system",
    version="1.0.0"
)


# Root endpoint
@app.get("/")
def root():
    return {
        "project": "BankFlow",
        "service": "Payment Provider API",
        "version": "1.0.0"
    }


# Health check endpoint
@app.get("/health")
def health_check():
    return {
        "status": "healthy",
        "service": "payment-provider-api"
    }


# Payment providers endpoint
@app.get("/payment-providers")
def get_payment_providers():

    if not DATA_FILE.is_file():
        raise HTTPException(
            status_code=503,
            detail="Payment provider data file not found"
        )

    try:
        with DATA_FILE.open("r", encoding="utf-8") as file:
            providers = json.load(file)

        return providers

    except (OSError, ValueError):
        raise HTTPException(
            status_code=500,
            detail="Unable to read payment provider data"
        )