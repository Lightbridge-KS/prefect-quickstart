# How to Setup and Run

## Prerequisites

- Python 3.12+
- [uv](https://docs.astral.sh/uv/) package manager

## Setup

```bash
# Clone and navigate to the project
cd prefect-quickstart

# Install dependencies
uv sync
```

## Running the Examples

### 1. Getting Started (`01_getting_started.py`)

Basic Prefect flow with tasks and `.map()` for parallel processing.

```bash
# Run as a script (one-off execution)
uv run python 01_getting_started.py

# This starts Prefect's serve mode, which:
# - Creates a deployment named "my-first-deployment"
# - Polls for scheduled runs
# - Press Ctrl+C to stop
```

### 2. REST API (`02_rest_api.py`)

FastAPI server exposing Prefect flows as HTTP endpoints.

```bash
# Start the API server
uv run uvicorn 02_rest_api:app --reload

# Server runs at http://localhost:8000
```

**Test endpoints:**

```bash
# Health check
curl http://localhost:8000/

# Process customers (sync)
curl "http://localhost:8000/process-customers?count=5"

# Process customers (async/background)
curl -X POST http://localhost:8000/process-customers/async \
  -H "Content-Type: application/json" \
  -d '{"count": 5}'

# Check job status
curl http://localhost:8000/jobs/<job_id>
```

Or use `test-api.http` with VS Code REST Client extension.

## Prefect UI (Optional)

To view flow runs in the Prefect dashboard:

```bash
# Start Prefect server (in a separate terminal)
uv run prefect server start

# Then run your flows - they'll appear in the UI at http://localhost:4200
```
