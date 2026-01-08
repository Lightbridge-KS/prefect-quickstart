# Prefect Quickstart

Educational repo for learning Prefect workflow orchestration.

## Structure

- `01_getting_started.py` - Basic flow/task with `.map()` and `.serve()`
- `02_rest_api.py` - FastAPI + Prefect integration patterns
- `test-api.http` - VS Code REST Client test file

## Run

```bash
uv sync                                      # Install deps
uv run python 01_getting_started.py          # Basic flow
uv run uvicorn 02_rest_api:app --reload      # REST API
```

## Docs

See `_docs/HowTo-Setup-and-Run.md` for detailed setup instructions.
