# FinAI Platform — Implementation Plan

**Enterprise Financial AI Knowledge Platform & AI Applications**

| Field | Value |
|---|---|
| **Document Type** | Implementation Roadmap |
| **Status** | Draft — Pre-Implementation |
| **Prerequisite** | [ARCHITECTURE.md](file:///Users/admin/Documents/CV/Personal%20Project/FinAI%20Data%20Platform/ARCHITECTURE.md) (Approved) |
| **Author** | Tech Lead / Platform Engineering |
| **Target Audience** | Engineering Team |
| **Last Updated** | 2026-07-22 |

---

## Table of Contents

1. [Implementation Overview](#implementation-overview)
2. [Project Evolution](#project-evolution)
3. [Phase 0 — Project Foundation](#phase-0--project-foundation)
4. [Phase 1 — Knowledge Platform Core](#phase-1--knowledge-platform-core)
5. [Phase 2 — Document Processing Pipeline](#phase-2--document-processing-pipeline)
6. [Phase 3 — Knowledge Repository & Retrieval](#phase-3--knowledge-repository--retrieval)
7. [Phase 4 — Knowledge APIs & Hybrid Search](#phase-4--knowledge-apis--hybrid-search)
8. [Phase 5 — Fraud Investigation Assistant](#phase-5--fraud-investigation-assistant)
9. [Phase 6 — Credit Risk Assistant](#phase-6--credit-risk-assistant)
10. [Phase 7 — Compliance Assistant](#phase-7--compliance-assistant)
11. [Phase 8 — Observability & AI Evaluation](#phase-8--observability--ai-evaluation)
12. [Phase 9 — Production Deployment & Scaling](#phase-9--production-deployment--scaling)
13. [Engineering Best Practices](#engineering-best-practices)

---

## Implementation Overview

### Principles

1. **Every phase produces a working, deployable system.** No dead-end branches.
2. **Never build features that are not immediately used.** No speculative infrastructure.
3. **Build infrastructure only when required.** Kafka arrives when the pipeline needs it, not before.
4. **Start simple, introduce complexity gradually.** Monolith-first, extract services later.
5. **Each phase prepares for the next.** Interfaces are designed for extensibility from day one.
6. **Each phase teaches one major engineering concept.** Learning is progressive and intentional.
7. **Each completed phase improves the architecture incrementally.** The system grows organically.

### Implementation Dependency Graph

```
Phase 0 (Foundation)
    │
    ▼
Phase 1 (Platform Core)
    │
    ▼
Phase 2 (Processing Pipeline) ──────────────────┐
    │                                             │
    ▼                                             │
Phase 3 (Knowledge Repository & Retrieval)        │
    │                                             │
    ▼                                             │
Phase 4 (Knowledge APIs & Hybrid Search)          │
    │                                             │
    ├──────────────┬──────────────┐               │
    ▼              ▼              ▼               │
Phase 5        Phase 6        Phase 7             │
(Fraud)       (Credit)      (Compliance)          │
    │              │              │               │
    └──────────────┴──────────────┘               │
                   │                              │
                   ▼                              │
            Phase 8 (Observability & Eval) <──────┘
                   │
                   ▼
            Phase 9 (Production Deployment)
```

### Milestone Timeline

| Phase | Name | Duration | Cumulative |
|---|---|---|---|
| 0 | Project Foundation | 1 week | Week 1 |
| 1 | Knowledge Platform Core | 2 weeks | Week 3 |
| 2 | Document Processing Pipeline | 2 weeks | Week 5 |
| 3 | Knowledge Repository & Retrieval | 2 weeks | Week 7 |
| 4 | Knowledge APIs & Hybrid Search | 2 weeks | Week 9 |
| 5 | Fraud Investigation Assistant | 3 weeks | Week 12 |
| 6 | Credit Risk Assistant | 2 weeks | Week 14 |
| 7 | Compliance Assistant | 2 weeks | Week 16 |
| 8 | Observability & AI Evaluation | 2 weeks | Week 18 |
| 9 | Production Deployment & Scaling | 2 weeks | Week 20 |
| **Total** | | **~20 weeks** | |

---

## Project Evolution

```
After Phase 0:  FastAPI backend + PostgreSQL + Docker Compose     ── "Hello World API"
       │
       ▼
After Phase 1:  Knowledge Platform with schemas + CRUD + MinIO    ── "Data Repository"
       │
       ▼
After Phase 2:  Kafka pipeline processing documents end-to-end    ── "Document Processor"
       │
       ▼
After Phase 3:  pgvector embeddings + semantic search             ── "Semantic Search Engine"
       │
       ▼
After Phase 4:  Hybrid search + reranking + Retrieval API         ── "Reusable Knowledge APIs"
       │
       ▼
After Phase 5:  LangGraph fraud agent + tool calling + reports    ── "Fraud Investigation AI"
       │
       ▼
After Phase 6:  Credit risk agent + financial analysis            ── "Credit Analysis AI"
       │
       ▼
After Phase 7:  Compliance agent + regulation comparison          ── "Compliance AI"
       │
       ▼
After Phase 8:  OpenTelemetry + Langfuse + Ragas evaluation       ── "Production-Monitored AI"
       │
       ▼
After Phase 9:  Kubernetes + Helm + HPA + GitHub Actions CI/CD   ── "Enterprise AI Platform"
```

---

## Phase 0 — Project Foundation

### Goal

Set up the project skeleton with FastAPI, PostgreSQL, Docker Compose, and the monorepo structure that all subsequent phases will build upon. By the end of this phase, you have a running API server with health checks, configuration management, and a clean architecture scaffold.

### Estimated Duration

**1 week**

### Learning Objectives

| Concept | Why It Matters |
|---|---|
| **FastAPI** | High-performance async Python framework used at Stripe, Uber, Netflix for internal APIs |
| **Clean Architecture** | Separates business logic from infrastructure — makes testing and refactoring trivial |
| **Dependency Injection** | FastAPI's `Depends()` enables testable, decoupled services used in every production backend |
| **Docker Compose** | Local multi-service orchestration — mirrors production container topology |
| **Repository Pattern** | Abstracts data access so you can swap PostgreSQL for any store without changing business logic |
| **Configuration Management** | Pydantic Settings — type-safe config from env vars, `.env` files, Vault (later) |

### Why This Phase Exists

Every production system needs a solid foundation. This phase establishes the patterns (clean architecture, dependency injection, repository pattern) that the entire platform will follow. Starting with these patterns from day one avoids costly refactors later.

### Architecture Changes

None — this is the initial scaffold. All subsequent phases extend this foundation.

### New Services

| Service | Technology | Purpose |
|---|---|---|
| `gateway` | FastAPI | API entry point, health checks, configuration validation |

### New APIs

| Method | Endpoint | Description |
|---|---|---|
| `GET` | `/health` | Health check (returns DB connectivity status) |
| `GET` | `/api/v1/info` | Platform version and configuration info |

### New Kafka Topics

None — Kafka is not introduced until Phase 2.

### Database Changes

| Table | Purpose |
|---|---|
| `alembic_version` | Schema migration tracking |

### Folder Structure

```
finai-platform/
├── README.md
├── ARCHITECTURE.md
├── IMPLEMENTATION_PLAN.md
├── pyproject.toml                    # Monorepo root (Python workspace)
├── Makefile                          # Common commands (lint, test, run)
├── .env.example                      # Environment variable template
├── .github/
│   └── workflows/
│       └── ci.yml                    # Lint + test on push
├── docker/
│   ├── docker-compose.yml            # Local dev environment
│   ├── docker-compose.override.yml   # Dev overrides (hot reload)
│   └── Dockerfile.base               # Shared base image
├── alembic/
│   ├── alembic.ini
│   ├── env.py
│   └── versions/                     # Migration scripts
├── libs/
│   └── common/
│       ├── __init__.py
│       ├── config.py                 # Pydantic Settings
│       ├── database.py               # AsyncSession factory
│       ├── exceptions.py             # Custom exception hierarchy
│       ├── logging.py                # Structured JSON logging
│       └── schemas.py                # Shared Pydantic models
├── services/
│   └── gateway/
│       ├── __init__.py
│       ├── main.py                   # FastAPI app factory
│       ├── api/
│       │   ├── __init__.py
│       │   ├── health.py             # Health check router
│       │   └── info.py               # Info router
│       ├── dependencies.py           # FastAPI Depends() providers
│       └── Dockerfile
└── tests/
    ├── conftest.py                   # Shared fixtures
    ├── unit/
    │   └── test_config.py
    └── integration/
        └── test_health.py
```

### Development Tasks

#### Task 0.1 — Initialize Monorepo

| Field | Value |
|---|---|
| **Objective** | Create the root project structure with `pyproject.toml`, `Makefile`, and `.gitignore`. |
| **Files to Create** | `pyproject.toml`, `Makefile`, `.gitignore`, `.env.example`, `README.md` |
| **Expected Output** | `make install` installs all dependencies. `make lint` runs ruff + mypy. |
| **Dependencies** | None |
| **Testing** | `make lint` passes with zero errors |
| **Completion Criteria** | Repo initialized, dependencies installable, linter configured |

#### Task 0.2 — Configuration Management

| Field | Value |
|---|---|
| **Objective** | Create `libs/common/config.py` using Pydantic `BaseSettings` to load all configuration from environment variables. |
| **Files to Create** | `libs/common/__init__.py`, `libs/common/config.py`, `.env.example` |
| **Expected Output** | `Settings()` loads `DATABASE_URL`, `REDIS_URL`, `LOG_LEVEL`, `DEBUG` from env or `.env` file. |
| **Dependencies** | Task 0.1 |
| **Testing** | Unit test verifying settings load from env vars and `.env` file |
| **Completion Criteria** | `from libs.common.config import get_settings` works, validates required fields, raises on missing |

#### Task 0.3 — Database Connection Layer

| Field | Value |
|---|---|
| **Objective** | Create async SQLAlchemy engine and session factory in `libs/common/database.py`. Configure Alembic for migrations. |
| **Files to Create** | `libs/common/database.py`, `alembic/alembic.ini`, `alembic/env.py` |
| **Expected Output** | `get_async_session()` yields an `AsyncSession`. Alembic can generate and apply migrations. |
| **Dependencies** | Task 0.2 |
| **Testing** | Integration test: connect to PostgreSQL, run a raw SQL query, verify result |
| **Completion Criteria** | `alembic upgrade head` runs without errors against Docker PostgreSQL |

#### Task 0.4 — Structured Logging

| Field | Value |
|---|---|
| **Objective** | Create JSON-structured logging in `libs/common/logging.py` using `structlog`. All log entries include `timestamp`, `level`, `service`, `trace_id` (placeholder). |
| **Files to Create** | `libs/common/logging.py` |
| **Expected Output** | `logger.info("message", key="value")` outputs JSON to stdout |
| **Dependencies** | Task 0.2 |
| **Testing** | Unit test verifying JSON log output format |
| **Completion Criteria** | All services use the shared logger; no `print()` statements |

#### Task 0.5 — Shared Exception Hierarchy

| Field | Value |
|---|---|
| **Objective** | Create a custom exception hierarchy in `libs/common/exceptions.py` (`FinAIError`, `NotFoundError`, `ValidationError`, `AuthenticationError`). Create a FastAPI exception handler that maps exceptions to HTTP status codes. |
| **Files to Create** | `libs/common/exceptions.py` |
| **Expected Output** | Exceptions are caught by the handler and returned as structured JSON error responses |
| **Dependencies** | Task 0.4 |
| **Testing** | Unit test: raise `NotFoundError("entity", "id")`, verify 404 JSON response |
| **Completion Criteria** | No bare `HTTPException` usage in any service; all errors use custom hierarchy |

#### Task 0.6 — FastAPI Gateway Service

| Field | Value |
|---|---|
| **Objective** | Create the `services/gateway/main.py` with app factory pattern, CORS, error handlers, health check router, and info router. |
| **Files to Create** | `services/gateway/main.py`, `services/gateway/api/health.py`, `services/gateway/api/info.py`, `services/gateway/dependencies.py` |
| **Expected Output** | `GET /health` returns `{"status": "healthy", "database": "connected"}`. `GET /api/v1/info` returns version info. |
| **Dependencies** | Tasks 0.3, 0.4, 0.5 |
| **Testing** | Integration test: start FastAPI via TestClient, hit `/health`, verify 200 |
| **Completion Criteria** | Gateway starts, connects to PostgreSQL, serves health check |

#### Task 0.7 — Docker Compose Setup

| Field | Value |
|---|---|
| **Objective** | Create `docker-compose.yml` with PostgreSQL 16, Redis 7.2, and the Gateway service. Hot-reload enabled for development. |
| **Files to Create** | `docker/docker-compose.yml`, `docker/docker-compose.override.yml`, `services/gateway/Dockerfile` |
| **Expected Output** | `docker compose up` starts all services. Gateway accessible at `http://localhost:8000`. |
| **Dependencies** | Task 0.6 |
| **Testing** | `curl http://localhost:8000/health` returns 200 |
| **Completion Criteria** | Full local dev environment running in Docker with hot reload |

#### Task 0.8 — CI Pipeline

| Field | Value |
|---|---|
| **Objective** | Create GitHub Actions workflow: lint (ruff + mypy) → unit tests → integration tests (with PostgreSQL service container). |
| **Files to Create** | `.github/workflows/ci.yml` |
| **Expected Output** | PR checks pass on GitHub |
| **Dependencies** | Task 0.7 |
| **Testing** | Push to branch, verify CI passes |
| **Completion Criteria** | Green CI on `main` branch |

### Implementation Order

```
Task 0.1 (Monorepo) → Task 0.2 (Config) → Task 0.3 (Database)
                                                 │
                          Task 0.4 (Logging) ────┤
                                                 │
                          Task 0.5 (Exceptions) ──┘
                                                 │
                                                 ▼
                          Task 0.6 (Gateway) → Task 0.7 (Docker) → Task 0.8 (CI)
```

### Testing Strategy

| Type | What | Tool |
|---|---|---|
| Unit | Config loading, exception hierarchy, logging format | pytest |
| Integration | Health endpoint with real PostgreSQL | pytest + TestClient + Docker PostgreSQL |
| Lint | Code style, type checking | ruff, mypy |

### Refactoring Tasks

None — this is the initial build.

### Deployment

| Component | Change |
|---|---|
| Docker | Base Dockerfile created. Gateway Dockerfile created. |
| Docker Compose | PostgreSQL 16, Redis 7.2, Gateway service. |
| Kubernetes | Not yet. |
| GitHub Actions | CI pipeline: lint + test on every push. |

### Acceptance Criteria

- [ ] `docker compose up` starts PostgreSQL, Redis, Gateway
- [ ] `GET /health` returns 200 with database connectivity status
- [ ] `GET /api/v1/info` returns platform version
- [ ] All tests pass in CI
- [ ] Structured JSON logs visible in container output
- [ ] Alembic migrations run successfully

### Definition of Done

A new engineer can clone the repo, run `docker compose up`, and have the full development environment running in under 3 minutes. CI is green. Documentation (README) explains setup steps.

### Stretch Goals

- Add pre-commit hooks (ruff format, mypy)
- Add Makefile targets: `make dev`, `make test`, `make lint`, `make migrate`
- Add OpenAPI docs customization (title, description, version)

### Interview Questions

| Question | Area |
|---|---|
| "Why use an async framework like FastAPI over Flask/Django?" | Backend Design |
| "Explain the Repository Pattern. When would you NOT use it?" | Architecture |
| "How does Dependency Injection work in FastAPI? Compare with Spring Boot DI." | Design Patterns |
| "What's the difference between Pydantic Settings and python-dotenv?" | Configuration |
| "How would you handle database connection pooling in an async Python app?" | Database |
| "Why use Alembic over Django migrations?" | Database |

### Recommended Resources

- [FastAPI Documentation — Bigger Applications](https://fastapi.tiangolo.com/tutorial/bigger-applications/)
- [SQLAlchemy 2.0 Async Tutorial](https://docs.sqlalchemy.org/en/20/orm/extensions/asyncio.html)
- [Cosmic Python — Architecture Patterns with Python](https://www.cosmicpython.com/)
- [Pydantic Settings Management](https://docs.pydantic.dev/latest/concepts/pydantic_settings/)

### Future Improvements

- Configuration will be extended with Vault integration in Phase 9
- Gateway will gain rate limiting and authentication in Phase 4
- Docker Compose will grow to include Kafka, MinIO in subsequent phases

---

## Phase 1 — Knowledge Platform Core

### Goal

Build the core data models, repository layer, and CRUD APIs for the Knowledge Platform. By the end of this phase, you can create, read, update, and delete documents and knowledge chunks via REST APIs, with data persisted in PostgreSQL and raw files stored in MinIO.

### Estimated Duration

**2 weeks**

### Learning Objectives

| Concept | Why It Matters |
|---|---|
| **SQLAlchemy 2.0 ORM** | Modern Python ORM with async support — used in every Python backend |
| **Repository Pattern (Deep Dive)** | Separates persistence logic from business logic; makes unit testing trivial |
| **Pydantic Schemas** | Request/response validation — eliminates entire categories of bugs |
| **MinIO / S3 API** | Object storage pattern used universally for document/file management |
| **Database Migrations** | Production-grade schema management — never manually ALTER TABLE |
| **CRUD API Design** | RESTful API design principles: resources, HTTP verbs, status codes, pagination |

### Why This Phase Exists

The Knowledge Platform is the foundation of the entire system. Before you can process documents, build embeddings, or run AI agents, you need a place to store and retrieve knowledge. This phase builds that storage layer with clean APIs.

### Architecture Changes

```
Before:  Gateway → PostgreSQL

After:   Gateway → Knowledge Platform Service → PostgreSQL + MinIO
```

### New Services

| Service | Technology | Purpose |
|---|---|---|
| `knowledge-platform` | FastAPI | CRUD APIs for documents and chunks |

### New APIs

| Method | Endpoint | Description |
|---|---|---|
| `POST` | `/api/v1/documents` | Upload a document (file + metadata) |
| `GET` | `/api/v1/documents` | List documents (with pagination, filtering) |
| `GET` | `/api/v1/documents/{id}` | Get document details |
| `DELETE` | `/api/v1/documents/{id}` | Soft-delete a document |
| `POST` | `/api/v1/documents/{id}/chunks` | Create chunks for a document |
| `GET` | `/api/v1/documents/{id}/chunks` | List chunks for a document |
| `GET` | `/api/v1/chunks/{id}` | Get a single chunk |
| `GET` | `/api/v1/collections` | List all knowledge collections |

### New Kafka Topics

None yet — CRUD APIs are synchronous in this phase.

### Database Changes

| Table | Purpose |
|---|---|
| `source_systems` | Registry of data source systems (as defined in ARCHITECTURE.md §15.2) |
| `documents` | Document metadata, status, quality scores |
| `knowledge_chunks` | Text chunks with metadata, entity annotations (embedding column added in Phase 3) |
| `collections` | Collection definitions with configuration |

### Folder Structure (New/Changed Files)

```
finai-platform/
├── libs/
│   └── common/
│       ├── models/
│       │   ├── __init__.py
│       │   ├── base.py               # Base SQLAlchemy model (id, created_at, updated_at)
│       │   ├── document.py            # Document, SourceSystem models
│       │   └── chunk.py               # KnowledgeChunk model
│       ├── repositories/
│       │   ├── __init__.py
│       │   ├── base.py                # Generic async CRUD repository
│       │   ├── document_repo.py       # Document-specific queries
│       │   └── chunk_repo.py          # Chunk-specific queries
│       ├── schemas/
│       │   ├── __init__.py
│       │   ├── document.py            # DocumentCreate, DocumentResponse, etc.
│       │   ├── chunk.py               # ChunkCreate, ChunkResponse
│       │   └── pagination.py          # PaginatedResponse
│       └── storage/
│           ├── __init__.py
│           └── minio_client.py        # MinIO async client wrapper
├── services/
│   └── knowledge-platform/
│       ├── __init__.py
│       ├── main.py                    # FastAPI app
│       ├── api/
│       │   ├── documents.py           # Document CRUD router
│       │   ├── chunks.py              # Chunk CRUD router
│       │   └── collections.py         # Collections router
│       ├── service/
│       │   ├── document_service.py    # Business logic layer
│       │   └── chunk_service.py
│       ├── dependencies.py
│       └── Dockerfile
├── alembic/
│   └── versions/
│       └── 001_create_core_tables.py  # Initial schema migration
└── tests/
    ├── unit/
    │   ├── test_document_repo.py
    │   └── test_chunk_repo.py
    └── integration/
        ├── test_document_api.py
        └── test_chunk_api.py
```

### Development Tasks

#### Task 1.1 — SQLAlchemy Models

| Field | Value |
|---|---|
| **Objective** | Create `Base`, `SourceSystem`, `Document`, `KnowledgeChunk` SQLAlchemy models matching ARCHITECTURE.md §15.2. |
| **Files to Create** | `libs/common/models/base.py`, `libs/common/models/document.py`, `libs/common/models/chunk.py` |
| **Expected Output** | Models define all columns, relationships, and constraints from the architecture |
| **Dependencies** | Phase 0 complete |
| **Testing** | Unit test: instantiate models, verify column types |
| **Completion Criteria** | Models match the ER diagram in ARCHITECTURE.md §15.2 |

#### Task 1.2 — Alembic Migration

| Field | Value |
|---|---|
| **Objective** | Generate and apply the initial Alembic migration for all Phase 1 tables. |
| **Files to Create** | `alembic/versions/001_create_core_tables.py` |
| **Expected Output** | `alembic upgrade head` creates all tables in PostgreSQL |
| **Dependencies** | Task 1.1 |
| **Testing** | Run migration, verify tables exist via `\dt` in psql |
| **Completion Criteria** | Migration is reversible (`alembic downgrade -1` drops tables cleanly) |

#### Task 1.3 — Generic Repository Base

| Field | Value |
|---|---|
| **Objective** | Create a generic async CRUD repository (`BaseRepository[T]`) with `create()`, `get_by_id()`, `list()`, `update()`, `delete()`. |
| **Files to Create** | `libs/common/repositories/base.py` |
| **Expected Output** | Type-safe generic repository that works with any SQLAlchemy model |
| **Dependencies** | Task 1.1 |
| **Testing** | Unit test with a mock model |
| **Completion Criteria** | Supports pagination, filtering by arbitrary fields, soft-delete |

#### Task 1.4 — Document Repository & Service

| Field | Value |
|---|---|
| **Objective** | Create `DocumentRepository` (extends `BaseRepository`) with document-specific queries (filter by collection, source_system, date range). Create `DocumentService` with upload logic (metadata → PostgreSQL, file → MinIO). |
| **Files to Create** | `libs/common/repositories/document_repo.py`, `services/knowledge-platform/service/document_service.py` |
| **Expected Output** | `document_service.upload(file, metadata)` stores file in MinIO and record in PostgreSQL |
| **Dependencies** | Tasks 1.2, 1.3 |
| **Testing** | Integration test: upload PDF, verify record in DB and file in MinIO |
| **Completion Criteria** | Upload, list, get, delete all work; MinIO stores raw files |

#### Task 1.5 — MinIO Client Wrapper

| Field | Value |
|---|---|
| **Objective** | Create an async MinIO client wrapper in `libs/common/storage/minio_client.py` supporting `upload()`, `download()`, `delete()`, `get_presigned_url()`. |
| **Files to Create** | `libs/common/storage/minio_client.py` |
| **Expected Output** | `minio_client.upload(bucket, key, data)` uploads to MinIO |
| **Dependencies** | Docker Compose with MinIO |
| **Testing** | Integration test: upload, download, verify content matches |
| **Completion Criteria** | Buckets auto-created on startup (`raw-documents`, `processed-documents`) |

#### Task 1.6 — Pydantic Schemas

| Field | Value |
|---|---|
| **Objective** | Create request/response schemas for all APIs: `DocumentCreate`, `DocumentResponse`, `DocumentListResponse`, `ChunkCreate`, `ChunkResponse`, `PaginatedResponse[T]`. |
| **Files to Create** | `libs/common/schemas/document.py`, `libs/common/schemas/chunk.py`, `libs/common/schemas/pagination.py` |
| **Expected Output** | All schemas have validation rules and JSON schema examples |
| **Dependencies** | Task 1.1 |
| **Testing** | Unit test: create schema with invalid data, verify validation error |
| **Completion Criteria** | 100% of API inputs/outputs covered by schemas |

#### Task 1.7 — Document CRUD API

| Field | Value |
|---|---|
| **Objective** | Create FastAPI router in `services/knowledge-platform/api/documents.py` with all document endpoints. Wire to `DocumentService` via Dependency Injection. |
| **Files to Create** | `services/knowledge-platform/api/documents.py`, `services/knowledge-platform/main.py`, `services/knowledge-platform/dependencies.py` |
| **Expected Output** | All document endpoints return correct responses with proper HTTP status codes |
| **Dependencies** | Tasks 1.4, 1.5, 1.6 |
| **Testing** | Integration test: full CRUD lifecycle via TestClient |
| **Completion Criteria** | OpenAPI docs show all endpoints with schemas |

#### Task 1.8 — Chunk CRUD API

| Field | Value |
|---|---|
| **Objective** | Create chunk endpoints: create chunks for a document, list chunks, get a chunk. |
| **Files to Create** | `services/knowledge-platform/api/chunks.py`, `libs/common/repositories/chunk_repo.py`, `services/knowledge-platform/service/chunk_service.py` |
| **Expected Output** | Chunks are linked to parent documents via foreign key |
| **Dependencies** | Task 1.7 |
| **Testing** | Integration test: create document → create chunks → list chunks → verify parent link |
| **Completion Criteria** | Chunks support metadata (JSONB) and entity (JSONB) columns |

#### Task 1.9 — Docker Compose Update

| Field | Value |
|---|---|
| **Objective** | Add MinIO to Docker Compose. Add the knowledge-platform service. |
| **Files to Create** | Update `docker/docker-compose.yml` |
| **Expected Output** | `docker compose up` starts PostgreSQL, Redis, MinIO, Gateway, Knowledge Platform |
| **Dependencies** | Task 1.7 |
| **Testing** | All services start, health checks pass |
| **Completion Criteria** | MinIO console accessible at `http://localhost:9001` |

#### Task 1.10 — Integration Tests & Documentation

| Field | Value |
|---|---|
| **Objective** | Write comprehensive integration tests for all endpoints. Update README with API examples. |
| **Files to Create** | `tests/integration/test_document_api.py`, `tests/integration/test_chunk_api.py` |
| **Expected Output** | >90% code coverage on API layer |
| **Dependencies** | Tasks 1.7, 1.8, 1.9 |
| **Testing** | `make test` passes |
| **Completion Criteria** | CI green. README includes curl examples for all endpoints. |

### Implementation Order

```
Task 1.1 (Models) → Task 1.2 (Migration) → Task 1.3 (Base Repo)
                                                 │
                          Task 1.5 (MinIO) ──────┤
                                                 │
                          Task 1.6 (Schemas) ─────┘
                                                 │
                                                 ▼
                    Task 1.4 (Doc Repo/Service) → Task 1.7 (Doc API)
                                                 │
                                                 ▼
                    Task 1.8 (Chunk API) → Task 1.9 (Docker) → Task 1.10 (Tests)
```

### Testing Strategy

| Type | What | Tool |
|---|---|---|
| Unit | Repository methods, schema validation | pytest + mock AsyncSession |
| Integration | Full API lifecycle (CRUD) | pytest + httpx.AsyncClient + Docker |
| API | Endpoint contracts, status codes, error responses | pytest + TestClient |

### Refactoring Tasks

- Move health check from Gateway into shared middleware (both services need it)
- Extract `BaseService` pattern if duplication appears between DocumentService and ChunkService

### Deployment

| Component | Change |
|---|---|
| Docker | New Dockerfile for knowledge-platform service |
| Docker Compose | Add MinIO (ports 9000, 9001). Add knowledge-platform service. |
| Kubernetes | Not yet |
| GitHub Actions | Add integration test job with PostgreSQL + MinIO service containers |

### Acceptance Criteria

- [ ] Upload a document (PDF) via API → stored in MinIO, metadata in PostgreSQL
- [ ] List documents with pagination and filtering by collection
- [ ] Create chunks for a document
- [ ] Retrieve chunks with parent document metadata
- [ ] Soft-delete a document
- [ ] MinIO buckets auto-created on startup

### Definition of Done

The Knowledge Platform Service is running, all CRUD APIs work, data persists across restarts, and integration tests pass in CI.

### Stretch Goals

- Implement bulk chunk creation endpoint (`POST /api/v1/documents/{id}/chunks/bulk`)
- Add document versioning (multiple versions of the same document)
- Add collection statistics endpoint

### Interview Questions

| Question | Area |
|---|---|
| "How would you design a multi-tenant data access layer?" | Database Design |
| "Explain async vs sync database access. When does async help?" | Performance |
| "How do you handle file uploads in a microservices architecture?" | System Design |
| "What's the difference between soft-delete and hard-delete? Tradeoffs?" | Data Management |
| "How would you implement pagination? Cursor vs. offset?" | API Design |

### Recommended Resources

- [SQLAlchemy 2.0 — Mapped Classes & ORM](https://docs.sqlalchemy.org/en/20/orm/)
- [MinIO Python SDK](https://min.io/docs/minio/linux/developers/python/API.html)
- [FastAPI — Bigger Applications (Multiple Files)](https://fastapi.tiangolo.com/tutorial/bigger-applications/)

### Future Improvements

- Embedding column will be added in Phase 3
- Document upload will trigger Kafka event in Phase 2
- Collections will get metadata taxonomy validation in Phase 4

---

## Phase 2 — Document Processing Pipeline

### Goal

Build the Kafka-powered document processing pipeline that transforms raw documents into cleaned, metadata-enriched text. This follows the first 8 stages of the Financial Processing Pipeline from ARCHITECTURE.md §6: Connector → Ingestion → Validation → Normalization → PII Detection → Parsing → Cleaning → Metadata Extraction.

### Estimated Duration

**2 weeks**

### Learning Objectives

| Concept | Why It Matters |
|---|---|
| **Apache Kafka** | Industry-standard event streaming — used at LinkedIn, Netflix, Uber for all data pipelines |
| **Event-Driven Architecture** | Decouples producers from consumers; each stage scales independently |
| **Worker Pattern** | Long-running consumers processing messages — the backbone of data engineering |
| **PII Detection** | Regulatory requirement in all financial systems — PDPA, GDPR, PCI-DSS |
| **Document Parsing** | Extracting text from PDFs/DOCX — foundational skill for any RAG system |
| **Dead-Letter Queues** | Production error handling — never lose data, always have a retry path |

### Why This Phase Exists

The Knowledge Platform needs a way to continuously ingest and process documents. A synchronous approach would block the API. Kafka provides durable, scalable, async processing — exactly what the architecture specifies.

### Architecture Changes

```
Before:  API → PostgreSQL + MinIO (synchronous CRUD)

After:   API → Kafka → Pipeline Workers → PostgreSQL + MinIO (async processing)
         Upload triggers event → stages process in sequence via Kafka topics
```

### New Services

| Service | Technology | Purpose |
|---|---|---|
| `pipeline-worker` | Python + aiokafka | Consumes Kafka events, executes pipeline stages |
| `connector-service` | FastAPI + schedulers | Triggers document syncs (simplified: file upload connector) |

### New APIs

| Method | Endpoint | Description |
|---|---|---|
| `POST` | `/api/v1/connectors/{id}/sync` | Trigger a connector sync |
| `GET` | `/api/v1/connectors/{id}/status` | Get sync status |
| `GET` | `/api/v1/pipeline/jobs/{id}` | Get pipeline job status |

### New Kafka Topics

| Topic | Partition Key | Purpose |
|---|---|---|
| `finai.document.uploaded` | `document_id` | Document uploaded, ready for processing |
| `finai.data.validated` | `document_id` | Document passed validation |
| `finai.data.cleaned` | `document_id` | Document cleaned, ready for embedding (Phase 3) |
| `finai.pipeline.dlq` | `document_id` | Failed processing (dead-letter queue) |

### Database Changes

| Table | Purpose |
|---|---|
| `processing_jobs` | Track pipeline job status per document (as in ARCHITECTURE.md §15.2) |
| `connector_configs` | Connector definitions and sync state |
| `sync_history` | History of connector sync runs |

### Folder Structure (New/Changed Files)

```
finai-platform/
├── libs/
│   └── common/
│       ├── events/
│       │   ├── __init__.py
│       │   ├── producer.py            # Kafka async producer wrapper
│       │   ├── consumer.py            # Kafka async consumer wrapper
│       │   └── schemas.py             # Event Pydantic models (DocumentUploaded, DataValidated, etc.)
│       ├── models/
│       │   ├── processing_job.py      # ProcessingJob model
│       │   └── connector.py           # ConnectorConfig model
│       └── pipeline/
│           ├── __init__.py
│           ├── validator.py           # Validation stage
│           ├── normalizer.py          # Normalization stage
│           ├── pii_detector.py        # PII detection (Presidio)
│           ├── parser.py              # PDF/DOCX/HTML text extraction
│           ├── cleaner.py             # Text cleaning and normalization
│           └── metadata_extractor.py  # Metadata extraction
├── services/
│   ├── connector-service/
│   │   ├── main.py
│   │   ├── api/
│   │   │   └── connectors.py
│   │   ├── connectors/
│   │   │   ├── base.py               # ConnectorInterface
│   │   │   └── file_upload.py        # File upload connector
│   │   └── Dockerfile
│   └── pipeline-worker/
│       ├── main.py                    # Worker entry point
│       ├── stages/
│       │   ├── validation_stage.py
│       │   ├── normalization_stage.py
│       │   ├── pii_stage.py
│       │   ├── parsing_stage.py
│       │   ├── cleaning_stage.py
│       │   └── metadata_stage.py
│       ├── worker.py                  # Kafka consumer loop
│       └── Dockerfile
└── tests/
    ├── unit/
    │   ├── test_validator.py
    │   ├── test_parser.py
    │   ├── test_cleaner.py
    │   └── test_pii_detector.py
    └── integration/
        ├── test_pipeline_e2e.py
        └── test_kafka_consumer.py
```

### Development Tasks

#### Task 2.1 — Kafka Infrastructure

| Field | Value |
|---|---|
| **Objective** | Add Kafka (KRaft mode) to Docker Compose. Create async producer/consumer wrappers in `libs/common/events/`. |
| **Files to Create** | `libs/common/events/producer.py`, `libs/common/events/consumer.py`, `libs/common/events/schemas.py` |
| **Expected Output** | Producer publishes JSON events. Consumer reads and deserializes them. |
| **Dependencies** | Phase 1 complete |
| **Testing** | Integration test: produce → consume → verify message content |
| **Completion Criteria** | Kafka running in Docker Compose, topics auto-created, producer/consumer tested |

#### Task 2.2 — Event Schemas

| Field | Value |
|---|---|
| **Objective** | Define Pydantic models for all pipeline events: `DocumentUploaded`, `DataValidated`, `DataCleaned`, `PipelineError`. |
| **Files to Create** | `libs/common/events/schemas.py` |
| **Expected Output** | All events have `document_id`, `timestamp`, `source`, and stage-specific fields |
| **Dependencies** | Task 2.1 |
| **Testing** | Unit test: serialize/deserialize events |
| **Completion Criteria** | Events match the payload schemas in ARCHITECTURE.md §14.2 |

#### Task 2.3 — Document Upload → Kafka Event

| Field | Value |
|---|---|
| **Objective** | Modify the document upload endpoint (Phase 1) to publish a `DocumentUploaded` event to Kafka after storing in MinIO. |
| **Files to Create** | Update `services/knowledge-platform/service/document_service.py` |
| **Expected Output** | Upload triggers Kafka event. Processing job record created with status `pending`. |
| **Dependencies** | Tasks 2.1, 2.2 |
| **Testing** | Integration test: upload document → verify Kafka event published → verify processing_job created |
| **Completion Criteria** | Upload is still fast (< 500ms); Kafka publish is fire-and-forget |

#### Task 2.4 — Validation Stage

| Field | Value |
|---|---|
| **Objective** | Implement validation logic (schema checks, file type verification, completeness) as defined in ARCHITECTURE.md §5.4. |
| **Files to Create** | `libs/common/pipeline/validator.py`, `services/pipeline-worker/stages/validation_stage.py` |
| **Expected Output** | Valid documents → `finai.data.validated`. Invalid → `finai.pipeline.dlq`. |
| **Dependencies** | Task 2.3 |
| **Testing** | Unit test: valid/invalid documents; verify correct routing |
| **Completion Criteria** | Validation rules from ARCHITECTURE.md §5.4 table are implemented |

#### Task 2.5 — Parser Stage

| Field | Value |
|---|---|
| **Objective** | Implement text extraction for PDF (PyMuPDF), DOCX (python-docx), HTML (BeautifulSoup), CSV (pandas). |
| **Files to Create** | `libs/common/pipeline/parser.py`, `services/pipeline-worker/stages/parsing_stage.py` |
| **Expected Output** | Binary files → plain text with structural markers |
| **Dependencies** | Task 2.4 |
| **Testing** | Unit test with sample PDF, DOCX, HTML files; verify text extraction quality |
| **Completion Criteria** | All formats from ARCHITECTURE.md §5.6 table are supported |

#### Task 2.6 — PII Detection Stage

| Field | Value |
|---|---|
| **Objective** | Integrate Microsoft Presidio for PII detection and masking (names, IDs, phone numbers, emails, account numbers). |
| **Files to Create** | `libs/common/pipeline/pii_detector.py`, `services/pipeline-worker/stages/pii_stage.py` |
| **Expected Output** | Text with PII masked: `[PERSON]`, `[PHONE]`, `****1234` |
| **Dependencies** | Task 2.5 |
| **Testing** | Unit test: text with known PII → verify all PII masked |
| **Completion Criteria** | PII types from ARCHITECTURE.md §5.5 table are detected |

#### Task 2.7 — Cleaning & Normalization Stage

| Field | Value |
|---|---|
| **Objective** | Implement text cleaning (whitespace normalization, boilerplate removal, encoding standardization) and normalization (dates, currencies). |
| **Files to Create** | `libs/common/pipeline/cleaner.py`, `libs/common/pipeline/normalizer.py`, `services/pipeline-worker/stages/cleaning_stage.py` |
| **Expected Output** | Clean, normalized text with quality score (0.0–1.0) |
| **Dependencies** | Task 2.6 |
| **Testing** | Unit test: dirty text → verify cleaned output |
| **Completion Criteria** | All operations from ARCHITECTURE.md §5.7 are implemented |

#### Task 2.8 — Metadata Extraction Stage

| Field | Value |
|---|---|
| **Objective** | Extract structured metadata from documents: document type, domain, keywords, dates. Rule-based extraction first; LLM-based classification as stretch goal. |
| **Files to Create** | `libs/common/pipeline/metadata_extractor.py`, `services/pipeline-worker/stages/metadata_stage.py` |
| **Expected Output** | Metadata JSONB matching schema in ARCHITECTURE.md §5.8 |
| **Dependencies** | Task 2.7 |
| **Testing** | Unit test: document with known metadata → verify extracted fields |
| **Completion Criteria** | Metadata schema matches ARCHITECTURE.md §5.8 JSON example |

#### Task 2.9 — Pipeline Worker Service

| Field | Value |
|---|---|
| **Objective** | Create the `pipeline-worker` service that consumes Kafka events and routes them through the pipeline stages in sequence. Implement DLQ routing for failures. |
| **Files to Create** | `services/pipeline-worker/main.py`, `services/pipeline-worker/worker.py` |
| **Expected Output** | Worker starts, consumes events, processes through all stages, publishes result |
| **Dependencies** | Tasks 2.4–2.8 |
| **Testing** | Integration test: upload document → verify it passes through all stages → final cleaned result in PostgreSQL |
| **Completion Criteria** | End-to-end pipeline works; DLQ captures failures; processing_job status updated at each stage |

#### Task 2.10 — Docker Compose & Tests

| Field | Value |
|---|---|
| **Objective** | Add Kafka to Docker Compose. Add pipeline-worker and connector services. Write E2E test. |
| **Files to Create** | Update `docker/docker-compose.yml`, `tests/integration/test_pipeline_e2e.py` |
| **Expected Output** | Full pipeline runs: upload → validate → parse → PII → clean → metadata → stored |
| **Dependencies** | Task 2.9 |
| **Testing** | E2E test with sample documents |
| **Completion Criteria** | `docker compose up` starts all services including Kafka; pipeline processes documents automatically |

### Implementation Order

```
Task 2.1 (Kafka) → Task 2.2 (Events) → Task 2.3 (Upload→Kafka)
                                              │
    Task 2.4 (Validation) ───────────────────┤
    Task 2.5 (Parser) ──────────────────────┤
    Task 2.6 (PII) ────────────────────────┤
    Task 2.7 (Cleaning) ──────────────────┤
    Task 2.8 (Metadata) ─────────────────┘
                                              │
                                              ▼
                    Task 2.9 (Worker) → Task 2.10 (Docker + E2E)
```

### Testing Strategy

| Type | What | Tool |
|---|---|---|
| Unit | Each pipeline stage individually (validator, parser, PII, cleaner, metadata) | pytest + sample files |
| Integration | Kafka produce/consume, pipeline worker E2E | pytest + Docker (Kafka, PostgreSQL, MinIO) |
| API | Connector sync endpoint, pipeline job status | pytest + TestClient |

### Refactoring Tasks

- Extract pipeline stage interface (`PipelineStage.process(event) → event`)
- Add circuit breaker pattern to Kafka producer for resilience

### Deployment

| Component | Change |
|---|---|
| Docker | New Dockerfiles for pipeline-worker, connector-service |
| Docker Compose | Add Kafka (KRaft), pipeline-worker, connector-service |
| Kubernetes | Not yet |
| GitHub Actions | Add Kafka service container to integration test job |

### Acceptance Criteria

- [ ] Upload a PDF → pipeline processes it through all stages automatically
- [ ] Pipeline job status tracks progress per stage
- [ ] Invalid documents are routed to DLQ
- [ ] PII (names, emails, phone numbers) is masked in cleaned output
- [ ] Metadata is extracted and stored as JSONB
- [ ] Worker handles Kafka consumer rebalancing gracefully

### Definition of Done

Uploading a document triggers the full processing pipeline. The cleaned, metadata-enriched text is stored in PostgreSQL. Pipeline failures are captured in DLQ with error details. All stages are independently testable.

### Stretch Goals

- Add LLM-based metadata extraction (GPT-4o-mini for document classification)
- Add Financial Entity Extraction stage (NER with spaCy)
- Implement consumer lag monitoring

### Interview Questions

| Question | Area |
|---|---|
| "Why use Kafka over RabbitMQ or Redis Streams for a data pipeline?" | System Design |
| "Explain consumer groups and partition rebalancing in Kafka." | Distributed Systems |
| "What is a Dead-Letter Queue? How do you replay DLQ messages?" | Error Handling |
| "How would you handle PII detection at scale? What if detection is wrong?" | Data Privacy |
| "How do you make pipeline stages idempotent?" | Distributed Systems |

### Recommended Resources

- [aiokafka Documentation](https://aiokafka.readthedocs.io/)
- [Microsoft Presidio — PII Detection](https://microsoft.github.io/presidio/)
- [PyMuPDF (fitz) Tutorial](https://pymupdf.readthedocs.io/)
- [Designing Data-Intensive Applications, Ch. 11 — Stream Processing](https://dataintensive.net/)

### Future Improvements

- Entity Extraction stage will be added as a stretch goal (or Phase 4 prerequisite)
- Pipeline will feed into Embedding stage in Phase 3
- Connector service will be extended with CDC adapters in Phase 9

---

## Phase 3 — Knowledge Repository & Retrieval

### Goal

Add vector embeddings (pgvector), semantic search, and the foundational retrieval capabilities. By the end of this phase, you can embed documents via OpenAI's API, store vectors in pgvector, and perform semantic search queries.

### Estimated Duration

**2 weeks**

### Learning Objectives

| Concept | Why It Matters |
|---|---|
| **Vector Embeddings** | Core of modern AI retrieval — every RAG system relies on embeddings |
| **pgvector & HNSW** | Vector indexing in PostgreSQL — avoids the complexity of a separate vector database |
| **Semantic Search** | Finding documents by meaning rather than keywords — the core of RAG |
| **Chunking Strategies** | How you split documents directly impacts retrieval quality |
| **Cosine Similarity** | Mathematical foundation of vector search |

### Why This Phase Exists

Without embeddings and semantic search, the Knowledge Platform is just a document store. This phase transforms it into an AI-ready knowledge base that can find relevant information based on meaning.

### Architecture Changes

```
Before:  Pipeline → Cleaned text in PostgreSQL (no search capability)

After:   Pipeline → Chunking → Embedding → pgvector Index → Semantic Search API
```

### New Services

| Service | Technology | Purpose |
|---|---|---|
| `embedding-service` | FastAPI + OpenAI SDK | Embed text chunks into vectors |

### New APIs

| Method | Endpoint | Description |
|---|---|---|
| `POST` | `/api/v1/embed` | Embed text chunks (used internally by pipeline) |
| `POST` | `/api/v1/search/semantic` | Semantic search with query embedding |

### New Kafka Topics

| Topic | Partition Key | Purpose |
|---|---|---|
| `finai.embedding.generated` | `document_id` | Chunks embedded, ready for indexing |
| `finai.knowledge.indexed` | `collection` | Knowledge indexed, available for search |

### Database Changes

| Change | Purpose |
|---|---|
| `CREATE EXTENSION vector` | Enable pgvector |
| Add `embedding VECTOR(3072)` column to `knowledge_chunks` | Store embeddings |
| Add `content_tsvector TSVECTOR` column to `knowledge_chunks` | Full-text search |
| Create HNSW index | Fast ANN search (ARCHITECTURE.md §7.3) |
| Create GIN index on tsvector | Fast keyword search |

### Folder Structure (New/Changed Files)

```
finai-platform/
├── libs/
│   └── common/
│       ├── pipeline/
│       │   ├── chunker.py              # Chunking strategies
│       │   ├── entity_extractor.py     # Financial entity extraction (NER)
│       │   └── embedder.py             # OpenAI embedding client
│       ├── repositories/
│       │   └── chunk_repo.py           # Add semantic search methods
│       └── search/
│           ├── __init__.py
│           └── semantic.py             # Semantic search logic
├── services/
│   ├── embedding-service/
│   │   ├── main.py
│   │   ├── api/
│   │   │   └── embed.py
│   │   ├── service/
│   │   │   └── embedding_service.py    # Batching, caching, fallback
│   │   └── Dockerfile
│   └── pipeline-worker/
│       └── stages/
│           ├── chunking_stage.py       # New stage
│           ├── entity_stage.py         # New stage
│           └── embedding_stage.py      # New stage
└── tests/
    ├── unit/
    │   ├── test_chunker.py
    │   └── test_semantic_search.py
    └── integration/
        ├── test_embedding_service.py
        └── test_semantic_search_api.py
```

### Development Tasks

#### Task 3.1 — pgvector Setup

| Field | Value |
|---|---|
| **Objective** | Enable pgvector extension, add `embedding VECTOR(3072)` column, create HNSW index. |
| **Files to Create** | `alembic/versions/002_add_pgvector.py` |
| **Expected Output** | `CREATE INDEX ... USING hnsw` succeeds; vector queries work |
| **Dependencies** | Phase 2 complete |
| **Testing** | Insert a sample vector, query by cosine distance, verify results |
| **Completion Criteria** | HNSW index created with `m=16, ef_construction=200` per ARCHITECTURE.md §5.12 |

#### Task 3.2 — Chunking Service

| Field | Value |
|---|---|
| **Objective** | Implement chunking strategies from ARCHITECTURE.md §5.10: recursive character, heading-based, row-level. |
| **Files to Create** | `libs/common/pipeline/chunker.py`, `services/pipeline-worker/stages/chunking_stage.py` |
| **Expected Output** | Document text → array of chunks with `chunk_index`, `parent_document_id`, `heading_path` |
| **Dependencies** | Task 3.1 |
| **Testing** | Unit test: chunk a 5000-token document → verify chunk sizes, overlap, metadata |
| **Completion Criteria** | Default chunk_size=1024, overlap=128 per ARCHITECTURE.md §5.10 |

#### Task 3.3 — Financial Entity Extraction

| Field | Value |
|---|---|
| **Objective** | Implement NER using spaCy for financial entities (currencies, amounts, organizations, dates). |
| **Files to Create** | `libs/common/pipeline/entity_extractor.py`, `services/pipeline-worker/stages/entity_stage.py` |
| **Expected Output** | Text → array of `{type, value, normalized_value, start, end}` |
| **Dependencies** | Task 3.2 |
| **Testing** | Unit test: "Transfer of $1.2M to Goldman Sachs" → entities: [amount: 1200000 USD, org: Goldman Sachs] |
| **Completion Criteria** | Entity types from ARCHITECTURE.md §5.9 table are recognized |

#### Task 3.4 — Embedding Service

| Field | Value |
|---|---|
| **Objective** | Create the embedding service with OpenAI SDK integration, batching (100 chunks per request), Redis caching (SHA-256 key), and fallback model. |
| **Files to Create** | `services/embedding-service/main.py`, `services/embedding-service/service/embedding_service.py`, `libs/common/pipeline/embedder.py` |
| **Expected Output** | `POST /embed` accepts text chunks, returns vectors. Cache hit skips API call. |
| **Dependencies** | Task 3.1 |
| **Testing** | Integration test: embed 10 chunks → verify vectors returned → embed same chunks → verify cache hit |
| **Completion Criteria** | Batching, caching, fallback model all working per ARCHITECTURE.md §5.11 |

#### Task 3.5 — Pipeline Integration (Chunking → Embedding → Indexing)

| Field | Value |
|---|---|
| **Objective** | Wire chunking, entity extraction, and embedding stages into the pipeline worker. After metadata extraction, documents flow through: entity extraction → chunking → embedding → indexing. |
| **Files to Create** | Update `services/pipeline-worker/worker.py` |
| **Expected Output** | Upload a document → full pipeline runs → chunks with embeddings stored in PostgreSQL |
| **Dependencies** | Tasks 3.2, 3.3, 3.4 |
| **Testing** | E2E test: upload PDF → verify chunks with embeddings in database |
| **Completion Criteria** | `knowledge_chunks` table has populated `embedding` and `entities` columns |

#### Task 3.6 — Semantic Search

| Field | Value |
|---|---|
| **Objective** | Implement semantic search: embed query → pgvector cosine distance query → return top-k results with scores. |
| **Files to Create** | `libs/common/search/semantic.py`, `services/knowledge-platform/api/search.py` |
| **Expected Output** | `POST /api/v1/search/semantic {"query": "AML thresholds", "top_k": 10}` returns relevant chunks |
| **Dependencies** | Task 3.5 |
| **Testing** | Integration test: ingest known documents → search → verify relevant results in top 5 |
| **Completion Criteria** | Search returns chunks with `score`, `content`, `metadata`, `entities` |

#### Task 3.7 — Docker Compose & E2E Tests

| Field | Value |
|---|---|
| **Objective** | Add embedding-service to Docker Compose. Write E2E test for the full ingest → search flow. |
| **Files to Create** | Update `docker/docker-compose.yml`, `tests/integration/test_semantic_search_api.py` |
| **Expected Output** | Upload documents → search by meaning → get relevant results |
| **Dependencies** | Task 3.6 |
| **Testing** | E2E test passes |
| **Completion Criteria** | Full flow works in Docker Compose |

### Testing Strategy

| Type | What | Tool |
|---|---|---|
| Unit | Chunking strategies, entity extraction | pytest |
| Integration | Embedding service with Redis caching, semantic search with pgvector | pytest + Docker |
| Performance | Embedding throughput (chunks/second), search latency (ms) | pytest-benchmark |

### Acceptance Criteria

- [ ] Documents are automatically chunked after cleaning
- [ ] Chunks are embedded via OpenAI API with Redis caching
- [ ] Embeddings stored in pgvector with HNSW index
- [ ] Semantic search returns relevant results ranked by cosine similarity
- [ ] Financial entities (currencies, amounts, orgs) are extracted and stored

### Definition of Done

End-to-end flow works: upload document → pipeline processes → chunks embedded → semantic search finds them. Search latency < 200ms for 100K chunks.

### Interview Questions

| Question | Area |
|---|---|
| "Explain how HNSW indexing works. What are the tradeoffs of `m` and `ef_construction`?" | Vector Databases |
| "Why pgvector over Pinecone? When would you switch?" | Design Tradeoffs |
| "How do you choose chunk size? What happens if chunks are too small or too large?" | RAG Engineering |
| "How would you handle embedding model version upgrades?" | Production AI |
| "What is the curse of dimensionality?" | ML Fundamentals |

### Recommended Resources

- [pgvector Documentation](https://github.com/pgvector/pgvector)
- [OpenAI Embeddings Guide](https://platform.openai.com/docs/guides/embeddings)
- [Chunking Strategies for RAG](https://www.pinecone.io/learn/chunking-strategies/)

---

## Phase 4 — Knowledge APIs & Hybrid Search

### Goal

Build the full Retrieval Pipeline from ARCHITECTURE.md §16: query rewriting, metadata filtering, vector search, keyword search, hybrid fusion (RRF), reranking (Cohere), and the unified Retrieval API. This phase makes the Knowledge Platform production-ready for downstream AI applications.

### Estimated Duration

**2 weeks**

### Learning Objectives

| Concept | Why It Matters |
|---|---|
| **Hybrid Search (RRF)** | Combines semantic + keyword for better recall — used in production RAG systems |
| **Neural Reranking** | Cross-encoder models dramatically improve precision over bi-encoder-only retrieval |
| **Query Rewriting** | LLM-based query optimization — a key RAG quality lever |
| **Metadata Filtering** | Pre-filtering by domain/date/type before vector search — essential for multi-collection platforms |
| **Full-Text Search (BM25)** | PostgreSQL TSVECTOR/GIN — catches exact matches semantic search misses |

### Why This Phase Exists

Semantic search alone is insufficient for production RAG. Hybrid search (vector + keyword) with reranking provides the retrieval quality needed for AI applications to generate accurate outputs.

### Architecture Changes

```
Before:  Semantic search only (vector cosine distance)

After:   Query Rewriting → Metadata Filter → [Vector + Keyword] → RRF Fusion → Reranking → Context Builder
```

### New Services

None — built into the existing `knowledge-platform` service.

### New APIs

| Method | Endpoint | Description |
|---|---|---|
| `POST` | `/api/v1/retrieve` | Unified retrieval API (hybrid search + reranking) |
| `POST` | `/api/v1/search/keyword` | Keyword search (BM25) |
| `GET` | `/api/v1/collections` | List collections with statistics |
| `GET` | `/api/v1/datasets` | List dataset versions |
| `POST` | `/api/v1/datasets/snapshot` | Create a dataset snapshot |

### Development Tasks

#### Task 4.1 — Full-Text Search (BM25)

| Field | Value |
|---|---|
| **Objective** | Add TSVECTOR column with GIN index. Implement keyword search using `ts_rank_cd`. |
| **Files to Create** | `libs/common/search/keyword.py`, migration for TSVECTOR |
| **Expected Output** | `POST /api/v1/search/keyword {"query": "BOT Circular 15/2565", "top_k": 10}` returns exact matches |
| **Dependencies** | Phase 3 complete |
| **Testing** | Search for regulation number → verify exact match returned |
| **Completion Criteria** | BM25 ranking working; GIN index created |

#### Task 4.2 — Metadata Filter Builder

| Field | Value |
|---|---|
| **Objective** | Build a filter builder that converts structured filter objects into PostgreSQL WHERE clauses for pre-filtering. |
| **Files to Create** | `libs/common/search/filters.py` |
| **Expected Output** | Filters support: collection, domain, document_type, jurisdiction, date_range |
| **Dependencies** | Task 4.1 |
| **Testing** | Unit test: filter object → SQL WHERE clause → correct results |
| **Completion Criteria** | Filters match the Retrieval API contract in ARCHITECTURE.md §5.13 |

#### Task 4.3 — Hybrid Search Fusion (RRF)

| Field | Value |
|---|---|
| **Objective** | Implement Reciprocal Rank Fusion: run vector + keyword search in parallel, merge with RRF formula (`k=60`). |
| **Files to Create** | `libs/common/search/hybrid.py` |
| **Expected Output** | Fused results ranked by combined RRF score |
| **Dependencies** | Tasks 4.1, Phase 3 semantic search |
| **Testing** | Integration test: query that matches keyword and semantic → verify fusion improves ranking |
| **Completion Criteria** | RRF formula matches ARCHITECTURE.md §5.14 |

#### Task 4.4 — Reranker Integration (Cohere)

| Field | Value |
|---|---|
| **Objective** | Integrate Cohere Rerank API. Pass top 20 RRF results to reranker, return top k. |
| **Files to Create** | `libs/common/search/reranker.py` |
| **Expected Output** | Reranked results with higher-quality ordering |
| **Dependencies** | Task 4.3 |
| **Testing** | Integration test: compare NDCG@10 with and without reranking |
| **Completion Criteria** | Graceful degradation: if Cohere is unavailable, return RRF results only |

#### Task 4.5 — Query Rewriter

| Field | Value |
|---|---|
| **Objective** | LLM-based query rewriting using GPT-4o-mini: optimize query for retrieval, extract structured filters, reject non-financial queries. |
| **Files to Create** | `libs/common/search/query_rewriter.py` |
| **Expected Output** | Raw query → rewritten query + extracted filters |
| **Dependencies** | Task 4.4 |
| **Testing** | Unit test: "regulations from last year about AML" → rewritten + filters `{date_range: 2025, domain: compliance}` |
| **Completion Criteria** | Timeout fallback: use raw query if rewriting exceeds 200ms |

#### Task 4.6 — Unified Retrieval API

| Field | Value |
|---|---|
| **Objective** | Create `POST /api/v1/retrieve` endpoint that chains: query rewriting → embedding → metadata filter → parallel search → RRF → reranking → context builder. |
| **Files to Create** | `services/knowledge-platform/api/retrieve.py`, `services/knowledge-platform/service/retrieval_service.py` |
| **Expected Output** | Full retrieval pipeline with response matching ARCHITECTURE.md §5.13 API contract |
| **Dependencies** | Tasks 4.2–4.5 |
| **Testing** | Integration test: ingest 100 documents → retrieve → verify relevance |
| **Completion Criteria** | Response includes `search_metadata` with timing breakdowns |

#### Task 4.7 — Dataset Versioning API

| Field | Value |
|---|---|
| **Objective** | Implement dataset snapshot and version listing APIs. |
| **Files to Create** | `services/knowledge-platform/api/datasets.py`, `services/knowledge-platform/service/dataset_service.py` |
| **Expected Output** | Create snapshot → list versions → compare versions |
| **Dependencies** | Task 4.6 |
| **Testing** | Integration test: create snapshot → ingest new docs → compare versions |
| **Completion Criteria** | Matches ARCHITECTURE.md §5.16 API contract |

#### Task 4.8 — Authentication & RBAC (Basic)

| Field | Value |
|---|---|
| **Objective** | Add JWT-based authentication to all APIs. Implement basic RBAC (roles → allowed collections) per ARCHITECTURE.md §17.2. |
| **Files to Create** | `libs/common/auth/jwt.py`, `libs/common/auth/rbac.py`, `services/gateway/middleware/auth.py` |
| **Expected Output** | All `/api/v1/*` endpoints require Bearer token. Collection access filtered by role. |
| **Dependencies** | Task 4.6 |
| **Testing** | Integration test: request without token → 401; request with limited role → filtered results |
| **Completion Criteria** | RBAC roles from ARCHITECTURE.md §17.2 table implemented |

### Testing Strategy

| Type | What | Tool |
|---|---|---|
| Unit | RRF algorithm, filter builder, query rewriter | pytest |
| Integration | End-to-end retrieval with real data | pytest + Docker |
| Performance | Retrieval latency P95 < 300ms benchmark | pytest-benchmark |

### Acceptance Criteria

- [ ] Hybrid search combines vector + keyword results via RRF
- [ ] Reranker improves result quality (measurable NDCG@10 improvement)
- [ ] Metadata filtering works (by collection, domain, date range)
- [ ] Query rewriting optimizes queries for retrieval
- [ ] All APIs require JWT authentication
- [ ] RBAC restricts collection access by role

### Definition of Done

The Retrieval API is production-ready: hybrid search with reranking, metadata filtering, authentication, and sub-300ms P95 latency. AI applications can now consume the Knowledge Platform.

### Interview Questions

| Question | Area |
|---|---|
| "Explain Reciprocal Rank Fusion. Why `k=60`?" | Information Retrieval |
| "What's the difference between a bi-encoder and a cross-encoder?" | ML |
| "How does BM25 work? When does it outperform semantic search?" | Information Retrieval |
| "How would you implement multi-tenant row-level security in PostgreSQL?" | Security |
| "What is NDCG@10 and how do you compute it?" | Evaluation |

---

## Phase 5 — Fraud Investigation Assistant

### Goal

Build the first AI application: a LangGraph-powered fraud investigation agent with tool calling, multi-step reasoning, report generation, and human-in-the-loop approval. This is the flagship application described in ARCHITECTURE.md §9.

### Estimated Duration

**3 weeks**

### Learning Objectives

| Concept | Why It Matters |
|---|---|
| **LangGraph** | State machine for AI agents — used for complex multi-step workflows |
| **Tool Calling** | LLM function calling — enables agents to interact with external systems |
| **RAG (Full Stack)** | End-to-end retrieval-augmented generation in production |
| **Prompt Engineering** | Designing effective prompts for reliable, accurate LLM outputs |
| **Human-in-the-Loop** | Agent workflow with approval gates — critical for financial applications |
| **Streaming (SSE)** | Server-Sent Events for real-time response streaming |

### Why This Phase Exists

The Fraud Investigation Assistant is the primary use case that demonstrates the full power of the platform: knowledge retrieval → AI reasoning → tool calling → report generation → human approval. It validates that the Knowledge Platform APIs work correctly for real business problems.

### Architecture Changes

```
Before:  Knowledge Platform APIs (no consumers)

After:   Fraud Agent (LangGraph) → Knowledge Platform APIs → Investigation Reports
         Agent Service runs LangGraph workflows with checkpointing
```

### New Services

| Service | Technology | Purpose |
|---|---|---|
| `agent-service` | FastAPI + LangGraph | Hosts AI application workflows |

### New APIs

| Method | Endpoint | Description |
|---|---|---|
| `POST` | `/api/v1/agents/fraud/invoke` | Start a fraud investigation |
| `GET` | `/api/v1/agents/fraud/stream/{id}` | Stream investigation progress (SSE) |
| `GET` | `/api/v1/agents/fraud/investigations/{id}` | Get investigation status and report |
| `POST` | `/api/v1/agents/fraud/investigations/{id}/approve` | Human approval/rejection |

### Development Tasks

#### Task 5.1 — LangGraph Setup & State Machine

| Field | Value |
|---|---|
| **Objective** | Define `InvestigationState` TypedDict and the LangGraph graph with all nodes (alert_triage, context_planner, parallel_fetch, evidence_analysis, risk_scoring, report_generation, human_review). |
| **Files to Create** | `services/agent-service/workflows/fraud/state.py`, `services/agent-service/workflows/fraud/graph.py` |
| **Expected Output** | Graph compiles and can be visualized. Nodes execute in sequence. |
| **Dependencies** | Phase 4 complete |
| **Testing** | Unit test: run graph with mock tools → verify state transitions |
| **Completion Criteria** | Graph matches ARCHITECTURE.md §9.4 |

#### Task 5.2 — Tool Definitions

| Field | Value |
|---|---|
| **Objective** | Implement all 8 tools from ARCHITECTURE.md §9.6. Each tool calls the Platform Retrieval API (`POST /api/v1/retrieve`). |
| **Files to Create** | `services/agent-service/workflows/fraud/tools.py` |
| **Expected Output** | Tools are callable by GPT-4o via function calling. Each returns structured data. |
| **Dependencies** | Task 5.1, Phase 4 Retrieval API |
| **Testing** | Integration test: call each tool → verify it returns data from the Knowledge Platform |
| **Completion Criteria** | All 8 tool schemas match ARCHITECTURE.md §9.6 |

#### Task 5.3 — Prompt Engineering

| Field | Value |
|---|---|
| **Objective** | Create the system prompt, context injection template, and report formatting instructions from ARCHITECTURE.md §9.7. |
| **Files to Create** | `services/agent-service/workflows/fraud/prompts.py` |
| **Expected Output** | Prompts produce accurate, well-structured investigation reports |
| **Dependencies** | Task 5.2 |
| **Testing** | Manual evaluation: run 5 sample cases, review report quality |
| **Completion Criteria** | Reports follow the output format in ARCHITECTURE.md §9.8 |

#### Task 5.4 — LangGraph Nodes Implementation

| Field | Value |
|---|---|
| **Objective** | Implement each LangGraph node: alert_triage (parse alert), context_planner (LLM decides tools), parallel_fetch (execute tools), evidence_analysis (LLM analyzes), risk_scoring (score + confidence), report_generation (format report). |
| **Files to Create** | `services/agent-service/workflows/fraud/nodes/` (one file per node) |
| **Expected Output** | Full investigation from alert to report |
| **Dependencies** | Tasks 5.1–5.3 |
| **Testing** | Integration test: end-to-end investigation with seed data |
| **Completion Criteria** | Conditional routing works (re-fetch on low confidence, escalation) |

#### Task 5.5 — Human-in-the-Loop

| Field | Value |
|---|---|
| **Objective** | Implement the human review gate. LangGraph pauses at `human_review` node. Workflow resumes when analyst approves/rejects via REST API. |
| **Files to Create** | `services/agent-service/workflows/fraud/nodes/human_review.py` |
| **Expected Output** | Investigation pauses at review. `POST /approve` resumes workflow. |
| **Dependencies** | Task 5.4 |
| **Testing** | Integration test: run investigation → verify it pauses → approve → verify it completes |
| **Completion Criteria** | LangGraph checkpointing ensures state survives service restarts |

#### Task 5.6 — SSE Streaming

| Field | Value |
|---|---|
| **Objective** | Implement Server-Sent Events streaming for real-time investigation progress. |
| **Files to Create** | `services/agent-service/api/stream.py` |
| **Expected Output** | Client connects to SSE endpoint, receives node completion events in real-time |
| **Dependencies** | Task 5.4 |
| **Testing** | Integration test: connect to SSE stream → run investigation → verify events received |
| **Completion Criteria** | Events include: `node_started`, `node_completed`, `tool_called`, `report_ready` |

#### Task 5.7 — Agent Service API

| Field | Value |
|---|---|
| **Objective** | Create FastAPI service with all endpoints: invoke, stream, status, approve. |
| **Files to Create** | `services/agent-service/main.py`, `services/agent-service/api/fraud.py`, `services/agent-service/dependencies.py` |
| **Expected Output** | All endpoints working, OpenAPI docs generated |
| **Dependencies** | Tasks 5.4–5.6 |
| **Testing** | Integration test: full lifecycle via API |
| **Completion Criteria** | Service runs in Docker Compose alongside all platform services |

#### Task 5.8 — Seed Data & E2E Test

| Field | Value |
|---|---|
| **Objective** | Create seed data (sample transactions, customers, merchants, policies, regulations) and run a full E2E test. |
| **Files to Create** | `tests/fixtures/seed_data/`, `tests/integration/test_fraud_investigation_e2e.py` |
| **Expected Output** | Upload seed data → ingest → embed → run fraud investigation → get report |
| **Dependencies** | Task 5.7 |
| **Testing** | E2E test: investigation produces a structured report with citations |
| **Completion Criteria** | Report includes risk score, evidence, timeline, regulatory references |

### Testing Strategy

| Type | What | Tool |
|---|---|---|
| Unit | State transitions, prompt templates, tool schemas | pytest |
| Integration | Agent E2E with real data, API lifecycle | pytest + Docker |
| AI Evaluation | Report quality (evidence completeness, citation accuracy) | Manual review + golden dataset |

### Acceptance Criteria

- [ ] Submit fraud alert → agent investigates autonomously
- [ ] Agent calls multiple tools to gather evidence
- [ ] Agent generates structured investigation report
- [ ] Report includes risk score, evidence, timeline, regulatory references
- [ ] Investigation pauses for human approval
- [ ] SSE streaming shows real-time progress
- [ ] LangGraph state survives service restart (checkpointing)

### Definition of Done

A fraud analyst can submit an alert, watch the AI agent investigate in real-time via SSE, review the generated report, and approve/reject it. The report follows the format in ARCHITECTURE.md §9.8.

### Interview Questions

| Question | Area |
|---|---|
| "How does LangGraph differ from LangChain AgentExecutor?" | Agent Frameworks |
| "Explain function calling in OpenAI API. How does it work internally?" | LLM Engineering |
| "How would you handle LLM hallucinations in a financial investigation tool?" | AI Safety |
| "Design a human-in-the-loop approval system for an AI agent." | System Design |
| "How do you evaluate the quality of a RAG-generated report?" | AI Evaluation |

---

## Phase 6 — Credit Risk Assistant

### Goal

Build the Credit Risk AI application following the same pattern as the Fraud Investigation Assistant. This validates that the platform supports multiple independent applications.

### Estimated Duration

**2 weeks**

### Learning Objectives

| Concept | Why It Matters |
|---|---|
| **Reusable Agent Patterns** | Extracting common agent infrastructure into shared code |
| **Financial Domain Modeling** | Cash flow analysis, DTI ratios, credit scoring — domain-specific AI |
| **Agent Composition** | Multiple agents sharing the same platform but with different workflows |

### Why This Phase Exists

The second application proves the platform is truly application-agnostic. It also demonstrates the reusability of the agent infrastructure built in Phase 5.

### Development Tasks

#### Task 6.1 — Credit Risk LangGraph Workflow

| Field | Value |
|---|---|
| **Objective** | Create state machine, nodes, and graph for credit risk assessment (ARCHITECTURE.md §10). |
| **Files to Create** | `services/agent-service/workflows/credit/state.py`, `services/agent-service/workflows/credit/graph.py`, `services/agent-service/workflows/credit/nodes/` |
| **Expected Output** | Agent analyzes customer financials and generates credit assessment report |
| **Dependencies** | Phase 5 complete |
| **Testing** | E2E test with seed credit data |
| **Completion Criteria** | Report includes financial summary, cash flow analysis, risk factors, recommendation |

#### Task 6.2 — Credit-Specific Tools

| Field | Value |
|---|---|
| **Objective** | Implement 7 tools from ARCHITECTURE.md §10.3 (customer financials, credit report, repayment history, cash flow, collateral, economic indicators, credit policies). |
| **Files to Create** | `services/agent-service/workflows/credit/tools.py` |
| **Expected Output** | All tools call Retrieval API with appropriate collection filters |
| **Dependencies** | Task 6.1 |
| **Testing** | Integration test: each tool returns structured data |
| **Completion Criteria** | Tools match ARCHITECTURE.md §10.3 table |

#### Task 6.3 — Credit API Endpoints & Seed Data

| Field | Value |
|---|---|
| **Objective** | Add credit risk endpoints to agent-service. Create seed data for credit assessments. |
| **Files to Create** | `services/agent-service/api/credit.py`, `tests/fixtures/seed_data/credit/` |
| **Expected Output** | Full credit assessment lifecycle via API |
| **Dependencies** | Task 6.2 |
| **Testing** | E2E test with seed data |
| **Completion Criteria** | Credit assessment report is accurate and well-structured |

### Refactoring Tasks

- Extract shared agent infrastructure from fraud workflow (base state, common tools, shared prompt patterns)
- Create `BaseAgentWorkflow` abstract class

### Acceptance Criteria

- [ ] Submit loan application → agent analyzes and generates credit assessment
- [ ] Report includes DTI ratio, cash flow analysis, risk factors
- [ ] Shared infrastructure between fraud and credit agents
- [ ] Both agents run concurrently without interference

---

## Phase 7 — Compliance Assistant

### Goal

Build the Compliance AI application with a focus on regulation comparison and gap analysis. This application heavily uses the dataset versioning API built in Phase 4.

### Estimated Duration

**2 weeks**

### Learning Objectives

| Concept | Why It Matters |
|---|---|
| **Document Comparison** | Semantic diff between document versions — core compliance requirement |
| **Temporal Queries** | Querying knowledge by time range — essential for regulatory tracking |
| **Multi-Step Reasoning** | Complex agent workflows with conditional branches |

### Development Tasks

#### Task 7.1 — Compliance LangGraph Workflow

| Field | Value |
|---|---|
| **Objective** | Create state machine for compliance workflow: detect regulatory change → compare versions → analyze impact → generate gap report (ARCHITECTURE.md §11). |
| **Files to Create** | `services/agent-service/workflows/compliance/` |
| **Expected Output** | Agent detects regulation changes and generates compliance gap reports |
| **Dependencies** | Phase 6 complete |
| **Testing** | E2E test: upload old and new regulation → agent detects changes → generates gap report |
| **Completion Criteria** | Report includes change summary, affected policies, gap analysis, timeline |

#### Task 7.2 — Compliance-Specific Tools

| Field | Value |
|---|---|
| **Objective** | Implement 5 tools from ARCHITECTURE.md §11.3 (regulation versions, internal policies, SOPs, document comparison, compliance history). |
| **Files to Create** | `services/agent-service/workflows/compliance/tools.py` |
| **Expected Output** | `compare_documents` tool uses embedding similarity to identify changed sections |
| **Dependencies** | Task 7.1 |
| **Testing** | Unit test: compare two regulation versions → identify changed sections |
| **Completion Criteria** | Tools match ARCHITECTURE.md §11.3 table |

#### Task 7.3 — Compliance API & Tests

| Field | Value |
|---|---|
| **Objective** | Add compliance endpoints. Create seed regulation data (old + new versions). |
| **Files to Create** | `services/agent-service/api/compliance.py`, `tests/fixtures/seed_data/compliance/` |
| **Expected Output** | Full compliance analysis lifecycle via API |
| **Dependencies** | Task 7.2 |
| **Testing** | E2E test |
| **Completion Criteria** | Three AI applications running concurrently on the platform |

### Acceptance Criteria

- [ ] Detect regulatory changes between document versions
- [ ] Generate compliance gap report with affected policies and SOPs
- [ ] Three independent agents (fraud, credit, compliance) all running
- [ ] All agents share the same Retrieval API and Knowledge Platform

---

## Phase 8 — Observability & AI Evaluation

### Goal

Add production observability (OpenTelemetry, Prometheus, Grafana) and AI-specific evaluation (Langfuse, Ragas). By the end of this phase, you have dashboards showing system health, latency, cost, and RAG quality metrics.

### Estimated Duration

**2 weeks**

### Learning Objectives

| Concept | Why It Matters |
|---|---|
| **OpenTelemetry** | Industry-standard observability framework — used at every major tech company |
| **Distributed Tracing** | Trace requests across microservices — essential for debugging |
| **Prometheus + Grafana** | Metrics collection and visualization — the standard for container monitoring |
| **Langfuse** | LLM observability — trace, log, and evaluate agent behavior |
| **Ragas** | RAG evaluation framework — measure retrieval and generation quality |
| **SLOs/SLIs** | Service Level Objectives — define and track reliability targets |

### Why This Phase Exists

You can't improve what you can't measure. This phase adds the observability layer needed to operate the platform in production: latency monitoring, cost tracking, RAG quality evaluation, and LLM tracing.

### Development Tasks

#### Task 8.1 — OpenTelemetry Integration

| Field | Value |
|---|---|
| **Objective** | Add OpenTelemetry instrumentation to all services: auto-instrumentation for FastAPI, SQLAlchemy, httpx; manual spans for critical paths. |
| **Files to Create** | `libs/common/telemetry/otel.py`, update all service `main.py` files |
| **Expected Output** | Every request generates a distributed trace with spans |
| **Dependencies** | Phase 7 complete |
| **Testing** | Integration test: verify traces appear in Jaeger/Tempo |
| **Completion Criteria** | Trace spans match ARCHITECTURE.md §18.3 example |

#### Task 8.2 — Prometheus Metrics

| Field | Value |
|---|---|
| **Objective** | Add Prometheus metrics endpoints to all services. Define metrics from ARCHITECTURE.md §18.2. |
| **Files to Create** | `libs/common/telemetry/metrics.py` |
| **Expected Output** | All services expose `/metrics` endpoint with custom metrics |
| **Dependencies** | Task 8.1 |
| **Testing** | Prometheus scrapes metrics successfully |
| **Completion Criteria** | All metrics from ARCHITECTURE.md §18.2 table are implemented |

#### Task 8.3 — Grafana Dashboards

| Field | Value |
|---|---|
| **Objective** | Create Grafana dashboards: System Health, Pipeline Performance, Retrieval Latency, LLM Cost, RAG Quality. |
| **Files to Create** | `infrastructure/grafana/dashboards/` |
| **Expected Output** | Pre-provisioned dashboards available on Grafana startup |
| **Dependencies** | Task 8.2 |
| **Testing** | Visual verification |
| **Completion Criteria** | Dashboard shows real-time data from running services |

#### Task 8.4 — Langfuse Integration

| Field | Value |
|---|---|
| **Objective** | Integrate Langfuse tracing into all LangGraph workflows. Log prompts, completions, token usage, cost per trace. |
| **Files to Create** | `libs/common/telemetry/langfuse.py`, update agent workflow nodes |
| **Expected Output** | Every agent invocation creates a Langfuse trace with generations and spans |
| **Dependencies** | Task 8.1 |
| **Testing** | Run fraud investigation → verify trace in Langfuse UI |
| **Completion Criteria** | Cost per investigation visible; prompt/completion logged |

#### Task 8.5 — Ragas Evaluation Pipeline

| Field | Value |
|---|---|
| **Objective** | Implement automated RAG evaluation using Ragas framework. Create golden dataset (50 QA pairs). Run nightly evaluation. |
| **Files to Create** | `services/evaluation-service/`, `tests/evaluation/golden_dataset.json` |
| **Expected Output** | Nightly report: Context Precision, Context Recall, Faithfulness, Answer Relevance |
| **Dependencies** | Task 8.4, Phase 4 Retrieval API |
| **Testing** | Run evaluation → verify metrics computed → verify stored in PostgreSQL |
| **Completion Criteria** | Metrics meet targets in ARCHITECTURE.md §5.15 |

#### Task 8.6 — Structured Logging & Alerting

| Field | Value |
|---|---|
| **Objective** | Ensure all services emit JSON-structured logs per ARCHITECTURE.md §18.4. Set up alerts for SLO breaches. |
| **Files to Create** | Update `libs/common/logging.py`, `infrastructure/prometheus/alert_rules.yml` |
| **Expected Output** | Logs follow standard format; alerts fire on SLO breach |
| **Dependencies** | Tasks 8.1–8.3 |
| **Testing** | Simulate SLO breach → verify alert fires |
| **Completion Criteria** | Alerts defined for: high latency, error rate spike, Kafka consumer lag |

### Deployment

| Component | Change |
|---|---|
| Docker Compose | Add Prometheus, Grafana, Jaeger (or Tempo), Langfuse, OTel Collector |
| Kubernetes | Not yet |

### Acceptance Criteria

- [ ] Distributed traces visible in Jaeger/Tempo
- [ ] Grafana dashboards show system health, latency, throughput
- [ ] Langfuse traces show LLM calls, token usage, cost
- [ ] Ragas evaluation runs nightly, metrics stored
- [ ] Alerts fire when SLOs are breached

### Interview Questions

| Question | Area |
|---|---|
| "Explain the three pillars of observability: logs, metrics, traces." | SRE |
| "What's the difference between an SLI, SLO, and SLA?" | Reliability |
| "How would you trace a request across 5 microservices?" | Distributed Systems |
| "How do you evaluate RAG quality? What metrics matter?" | AI Evaluation |
| "How do you track LLM API costs in a multi-tenant system?" | FinOps |

---

## Phase 9 — Production Deployment & Scaling

### Goal

Deploy the platform to Kubernetes with Helm charts, CI/CD via GitHub Actions, HPA for auto-scaling, and production-grade security (Vault, mTLS, audit logs). This phase transforms the project from a local Docker Compose setup into a production-ready deployment.

### Estimated Duration

**2 weeks**

### Learning Objectives

| Concept | Why It Matters |
|---|---|
| **Kubernetes** | Industry-standard container orchestration — required for any production deployment |
| **Helm** | Package manager for Kubernetes — templated, reproducible deployments |
| **HPA (Horizontal Pod Autoscaler)** | Auto-scale based on metrics — essential for variable workloads |
| **GitHub Actions CI/CD** | Automated build, test, deploy pipeline — production standard |
| **KEDA** | Event-driven autoscaling — scale Kafka consumers based on lag |
| **HashiCorp Vault** | Secrets management — no hardcoded secrets in production |

### Why This Phase Exists

Everything built so far runs in Docker Compose. Production requires Kubernetes for orchestration, Helm for deployment management, autoscaling for variable loads, and proper secrets management.

### Development Tasks

#### Task 9.1 — Helm Chart Structure

| Field | Value |
|---|---|
| **Objective** | Create Helm charts for all services following the structure in ARCHITECTURE.md §19.3. |
| **Files to Create** | `infrastructure/helm/finai-platform/` (sub-charts per service) |
| **Expected Output** | `helm install finai ./infrastructure/helm/finai-platform` deploys all services to K8s |
| **Dependencies** | Phase 8 complete |
| **Testing** | Deploy to local K8s (Kind/Minikube), verify all pods running |
| **Completion Criteria** | Charts include deployments, services, HPAs, PDBs, network policies |

#### Task 9.2 — Kubernetes Manifests

| Field | Value |
|---|---|
| **Objective** | Define namespaces, resource quotas, network policies, and RBAC per ARCHITECTURE.md §19.2. |
| **Files to Create** | `infrastructure/k8s/namespaces.yaml`, `infrastructure/k8s/resource-quotas.yaml` |
| **Expected Output** | 4 namespaces: `finai-platform`, `finai-apps`, `finai-data`, `finai-observ` |
| **Dependencies** | Task 9.1 |
| **Testing** | Apply manifests, verify namespace isolation |
| **Completion Criteria** | Resource quotas match ARCHITECTURE.md §19.2 table |

#### Task 9.3 — HPA & KEDA Configuration

| Field | Value |
|---|---|
| **Objective** | Configure HPA for API services (CPU/latency-based) and KEDA for pipeline workers (Kafka lag-based). |
| **Files to Create** | HPA and KEDA manifests in Helm templates |
| **Expected Output** | Services auto-scale under load |
| **Dependencies** | Task 9.2 |
| **Testing** | Load test → verify pod scaling |
| **Completion Criteria** | HPA config matches ARCHITECTURE.md §19.6 YAML |

#### Task 9.4 — CI/CD Pipeline

| Field | Value |
|---|---|
| **Objective** | Create GitHub Actions workflow: lint → test → build Docker → push to registry → deploy to dev → integration test → promote to staging. |
| **Files to Create** | `.github/workflows/cd.yml` |
| **Expected Output** | Push to main → auto-deploy to dev. Manual approval for staging/production. |
| **Dependencies** | Tasks 9.1–9.3 |
| **Testing** | Push a change → verify it deploys to dev cluster |
| **Completion Criteria** | Pipeline matches ARCHITECTURE.md §19.4 |

#### Task 9.5 — Secrets Management (Vault)

| Field | Value |
|---|---|
| **Objective** | Deploy HashiCorp Vault. Migrate all secrets (DB passwords, API keys) from env vars to Vault. |
| **Files to Create** | `infrastructure/vault/`, Vault agent injector configuration |
| **Expected Output** | No secrets in ConfigMaps, env vars, or images. All injected from Vault. |
| **Dependencies** | Task 9.4 |
| **Testing** | Rotate a secret → verify service picks up new value without restart |
| **Completion Criteria** | Secrets management per ARCHITECTURE.md §17.4 |

#### Task 9.6 — Audit Logging

| Field | Value |
|---|---|
| **Objective** | Implement audit logging per ARCHITECTURE.md §17.6. Log all authentication, data access, and administrative actions. |
| **Files to Create** | `libs/common/audit/audit_logger.py`, migration for `audit_events` table |
| **Expected Output** | Every API call creates an audit event with user, action, resource, timestamp |
| **Dependencies** | Task 9.4 |
| **Testing** | Integration test: perform actions → verify audit events in database |
| **Completion Criteria** | All event categories from ARCHITECTURE.md §17.6 table are logged |

#### Task 9.7 — Load Testing & Documentation

| Field | Value |
|---|---|
| **Objective** | Run load tests (Locust) against deployed system. Verify latency SLOs. Create operations runbook. |
| **Files to Create** | `tests/load/locustfile.py`, `docs/operations-runbook.md` |
| **Expected Output** | Retrieval P95 < 300ms under 100 concurrent users |
| **Dependencies** | All Phase 9 tasks |
| **Testing** | Load test results |
| **Completion Criteria** | Latency budgets from ARCHITECTURE.md §18.5 met |

### Deployment

| Component | Change |
|---|---|
| Docker | Multi-stage production Dockerfiles for all services |
| Docker Compose | Still available for local development |
| Kubernetes | Full deployment: 4 namespaces, all services, StatefulSets for data stores |
| Helm | Sub-chart per service. Values files per environment (dev, staging, prod). |
| GitHub Actions | Full CI/CD pipeline: lint → test → build → deploy → verify |

### Acceptance Criteria

- [ ] All services deployed to Kubernetes via Helm
- [ ] HPA scales services under load
- [ ] KEDA scales pipeline workers based on Kafka lag
- [ ] CI/CD pipeline auto-deploys to dev, manual approval for staging/prod
- [ ] No secrets in env vars, ConfigMaps, or images
- [ ] Audit logs capture all significant actions
- [ ] P95 latency meets SLO targets under load

### Definition of Done

The FinAI Platform is deployed on Kubernetes, auto-scaling, monitored, and meeting all SLOs. CI/CD pipeline automates the full build-test-deploy cycle. An operations runbook enables on-call engineers to operate the system.

### Interview Questions

| Question | Area |
|---|---|
| "Explain the difference between a Deployment and a StatefulSet in Kubernetes." | Infrastructure |
| "How does HPA work? What metrics can you scale on?" | Scaling |
| "Design a CI/CD pipeline for a microservices platform." | DevOps |
| "How do you manage secrets in a Kubernetes cluster?" | Security |
| "What is a blue/green deployment? When would you use it?" | Deployment |

---

## Engineering Best Practices

### Code Quality

| Practice | Implementation |
|---|---|
| **Clean Architecture** | Every service follows: API Layer → Service Layer → Repository Layer → Models |
| **Repository Pattern** | All database access through typed repository classes |
| **Dependency Injection** | FastAPI `Depends()` for all service dependencies |
| **Configuration Management** | Pydantic Settings — validated, typed, environment-aware |
| **Linting** | ruff (format + lint), mypy (type checking) |
| **Code Review** | PR template with checklist: tests, docs, migration, backward compatibility |

### Error Handling

| Practice | Implementation |
|---|---|
| **Custom Exception Hierarchy** | `FinAIError → NotFoundError, ValidationError, AuthError, RateLimitError` |
| **Retry Strategy** | `tenacity` library with exponential backoff for external API calls |
| **Circuit Breaker** | `pybreaker` for OpenAI API, Cohere API — prevent cascade failures |
| **Dead-Letter Queues** | All Kafka consumers route failures to DLQ after 3 retries |
| **Graceful Degradation** | Reranker unavailable → use RRF only. Embedding cache miss → call API. |

### Observability

| Practice | Implementation |
|---|---|
| **Structured Logging** | JSON logs with `trace_id`, `service`, `level`, `timestamp` |
| **Distributed Tracing** | OpenTelemetry auto-instrumentation + manual spans |
| **Metrics** | Prometheus counters, histograms, gauges for all SLIs |
| **Alerting** | Prometheus alert rules → Grafana notifications |
| **LLM Observability** | Langfuse tracing for all agent workflows |

### Testing Pyramid

```
                    ┌───────────┐
                    │  E2E / UI │  < 5% (smoke tests)
                ┌───┴───────────┴───┐
                │ Integration Tests │  ~25% (API + DB + Kafka)
            ┌───┴───────────────────┴───┐
            │      Unit Tests           │  ~70% (business logic)
            └───────────────────────────┘
```

---

*End of Implementation Plan.*
