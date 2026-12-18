# Development

## Package structure

The project uses a `src` layout. Library code lives in `src/aioq`, tests in
`tests`, runnable examples in `demo`, and documentation in `docs`.

```text
src/aioq/
├── app.py             # Task, cron and hook registration
├── task.py            # Task definitions and job construction
├── models.py          # Job data and lifecycle statuses
├── worker.py          # Worker lifecycle, concurrency and cron scheduling
├── execution.py       # One job attempt, hooks, metrics and outcome
├── cli.py             # Command-line entry points
├── cron.py            # Cron definitions and occurrence calculations
├── hooks.py           # Lifecycle callback dispatch
├── retry.py           # Retry delay calculation
├── metrics.py         # Optional Prometheus collectors
├── constants.py       # Shared defaults
├── exceptions.py      # Public exception types
├── backends/
│   ├── base.py        # Broker contract and common lifecycle helpers
│   ├── sql/
│   │   ├── base.py            # SQLBroker, row conversion and dependencies
│   │   ├── tables.py          # Shared queries for the bundled SQL brokers
│   │   ├── postgres_schema.py # PostgreSQL DDL and upgrades
│   │   └── mysql_schema.py    # MySQL DDL and upgrades
│   ├── postgres.py    # asyncpg operations and atomic claims
│   ├── mysql.py       # aiomysql operations and claim transactions
│   ├── redis.py       # Redis storage, queues and Lua operations
│   ├── redis_keys.py  # Key names and priority tiers
│   └── memory.py      # In-process storage
└── dashboard/
    ├── app.py         # Application factory and router composition
    ├── pages.py       # HTML page routes
    ├── api.py         # JSON queries and job actions
    ├── monitoring.py  # SSE, health checks and optional metrics
    ├── helpers.py     # Shared validation and broker reads
    ├── static/        # Dashboard stylesheet
    └── templates/     # Jinja pages and shared fragments
```

The worker reserves a concurrency slot before claiming a job. It delegates
each attempt to `JobExecution`, which publishes the outcome and runs the
corresponding hooks. The worker owns shutdown and drains in-flight attempts
before disconnecting.

Keep backend-independent behavior in `BaseBroker`. Custom SQL backends can
import `SQLBroker` and the row helpers from `aioq.backends.sql`. The bundled
drivers also share `TableBroker`, which builds statements for the aioq schema,
polls for runnable jobs and rechecks dependencies after writes.
`SQLBroker.job_to_row()` defines the insert columns and values together.
Driver-specific conversions, placeholders and claim transactions stay in the
concrete backend.

Dashboard router factories receive the owning `Aioq` instance. Each dashboard
therefore keeps its own broker, templates and metrics registry. The public
`create_dashboard` factory is exported from both `aioq.dashboard` and
`aioq.dashboard.app`. Both the initial overview and the HTML event stream
render `templates/_overview.html`. Keep common styles in `static/dashboard.css`
and include `root_path` in links so a mounted dashboard stays under its prefix.

## Local checks

```bash
uv sync --extra dev
uv run pytest
uvx ruff check .
uvx ruff format --check .
```

The regular tests use in-memory storage, fakeredis or mocked database drivers.
Redis integration tests use `redis://localhost:6380` and skip when it is
unavailable. Use a dedicated test instance because these tests clear all
`aioq:*` keys on that instance. PostgreSQL and
MySQL unit tests do not require live databases.
