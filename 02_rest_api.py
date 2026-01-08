"""
REST API on top of Prefect flows using FastAPI.

Run with: uvicorn 02_rest_api:app --reload
Test with: curl http://localhost:8000/process-customers
"""

import random
from typing import Any

from fastapi import FastAPI, BackgroundTasks
from pydantic import BaseModel
from prefect import flow, task

app = FastAPI(title="Prefect REST API Example")


# ============================================================
# Prefect Tasks & Flows
# ============================================================


@task
def get_customer_ids(count: int = 10) -> list[str]:
    """Fetch customer IDs (simulated)."""
    return [f"customer{n}" for n in random.choices(range(100), k=count)]


@task
def process_customer(customer_id: str) -> dict[str, Any]:
    """Process a single customer."""
    return {"customer_id": customer_id, "status": "processed"}


@flow
def process_customers_flow(count: int = 10) -> list[dict[str, Any]]:
    """Flow that processes multiple customers."""
    customer_ids = get_customer_ids(count)
    futures = process_customer.map(customer_ids)
    # .result() resolves all futures to their actual values
    return futures.result()


# ============================================================
# REST API Endpoints
# ============================================================


class ProcessRequest(BaseModel):
    """Request model for processing customers."""

    count: int = 10


class ProcessResponse(BaseModel):
    """Response model for processed customers."""

    results: list[dict[str, Any]]
    flow_run_name: str | None = None


@app.get("/")
def root():
    """Health check endpoint."""
    return {"status": "ok", "message": "Prefect REST API is running"}


@app.post("/process-customers", response_model=ProcessResponse)
def process_customers_sync(request: ProcessRequest):
    """
    Synchronous endpoint - waits for flow to complete.

    The flow runs in the same process and blocks until done.
    Good for quick operations where you need immediate results.
    """
    state = process_customers_flow(count=request.count, return_state=True)
    return ProcessResponse(
        results=state.result(),
        flow_run_name=state.name,
    )


@app.get("/process-customers")
def process_customers_get(count: int = 10):
    """
    Simple GET endpoint for quick testing.

    Test with: curl http://localhost:8000/process-customers?count=5
    """
    results = process_customers_flow(count=count)
    return {"results": results}


# ============================================================
# Async / Background Processing Pattern
# ============================================================

# In-memory store for demo (use Redis/DB in production)
job_store: dict[str, dict] = {}


@app.post("/process-customers/async")
async def process_customers_async(
    request: ProcessRequest,
    background_tasks: BackgroundTasks
):
    """
    Asynchronous endpoint - returns immediately, processes in background.

    Use this pattern for long-running flows where you don't want
    to block the HTTP response.
    """
    import uuid
    job_id = str(uuid.uuid4())
    job_store[job_id] = {"status": "pending", "results": None}

    def run_flow():
        results = process_customers_flow(count=request.count)
        job_store[job_id] = {"status": "completed", "results": results}

    background_tasks.add_task(run_flow)
    return {"job_id": job_id, "status": "pending"}


@app.get("/jobs/{job_id}")
def get_job_status(job_id: str):
    """Check status of an async job."""
    if job_id not in job_store:
        return {"error": "Job not found"}
    return {"job_id": job_id, **job_store[job_id]}


if __name__ == "__main__":
    import uvicorn
    uvicorn.run(app, host="0.0.0.0", port=8000)
