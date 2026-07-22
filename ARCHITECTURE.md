# FinAI Platform

**Enterprise Financial AI Knowledge Platform & AI Applications**

| Field | Value |
|---|---|
| **Document Type** | Architecture Design Document |
| **Status** | Draft — Pre-Implementation |
| **Author** | Platform Architecture Team |
| **Target Audience** | Engineering, Infrastructure, AI/ML, Security, SRE |
| **Last Updated** | 2026-07-22 |
| **Review Cycle** | Quarterly |

---

## Table of Contents

1. [Executive Summary](#1-executive-summary)
2. [Architecture Overview](#2-architecture-overview)
3. [Part I — Financial AI Knowledge Platform](#3-part-i--financial-ai-knowledge-platform)
4. [Knowledge Categories](#4-knowledge-categories)
5. [Platform Components](#5-platform-components)
6. [Financial Processing Pipeline](#6-financial-processing-pipeline)
7. [Knowledge Repository](#7-knowledge-repository)
8. [Part II — AI Applications](#8-part-ii--ai-applications)
9. [Fraud Investigation Assistant](#9-application-1--fraud-investigation-assistant)
10. [Credit Risk Assistant](#10-application-2--credit-risk-assistant)
11. [Compliance Assistant](#11-application-3--compliance-assistant)
12. [Customer Support Copilot](#12-application-4--customer-support-copilot)
13. [Microservices Architecture](#13-microservices-architecture)
14. [Event Driven Architecture](#14-event-driven-architecture)
15. [Database Design](#15-database-design)
16. [Retrieval Pipeline](#16-retrieval-pipeline)
17. [Security](#17-security)
18. [Observability](#18-observability)
19. [Deployment](#19-deployment)
20. [Scalability](#20-scalability)
21. [Technology Stack](#21-technology-stack)
22. [Design Decisions & Technology Tradeoffs](#22-design-decisions--technology-tradeoffs)
23. [Failure Scenarios](#23-failure-scenarios)
24. [Future Evolution](#24-future-evolution)

---

## 1. Executive Summary

The **FinAI Platform** is an enterprise-grade system that transforms raw financial data, institutional knowledge, and regulatory frameworks into AI-ready knowledge assets, then exposes that knowledge through reusable APIs consumed by independent AI applications solving real banking and fintech business problems.

The system is divided into two architecturally distinct parts:

- **Part I — Financial AI Knowledge Platform**: A reusable, application-agnostic infrastructure layer inspired by NVIDIA AI Data Platform, Databricks, Snowflake, and Palantir Foundry. It ingests, validates, normalizes, embeds, indexes, and serves trusted financial knowledge. It contains **zero** business logic — it never generates reports, performs investigations, or recommends business actions.
- **Part II — AI Applications**: Independent domain-specific agents that consume the Knowledge Platform through its APIs. Applications perform reasoning, planning, tool calling, report generation, and human-in-the-loop workflows. Applications can be added, removed, or replaced without modifying the platform.

**Design Principles:**

1. **Platform ≠ Application.** The Knowledge Platform is a data utility. It builds and serves knowledge; it does not interpret it.
2. **API-first boundary.** Applications never access platform databases directly. Every interaction flows through versioned REST APIs.
3. **Event-driven processing.** All ingestion and transformation is asynchronous, durable, and independently scalable via Kafka.
4. **Observable by default.** Every service emits structured logs, distributed traces (OpenTelemetry), and Prometheus metrics.
5. **Security at every layer.** PII is detected and masked before storage. All APIs require JWT authentication with RBAC enforcement.

---

## 2. Architecture Overview

```
┌─────────────────────────────────────────────────────────────────────────────────────────┐
│                                   AI APPLICATIONS (Part II)                             │
│  ┌──────────────┐  ┌──────────────┐  ┌──────────────┐  ┌──────────────────────────┐    │
│  │    Fraud      │  │  Credit Risk │  │  Compliance  │  │  Customer Support        │    │
│  │ Investigation │  │  Assistant   │  │  Assistant   │  │  Copilot                 │    │
│  │  Assistant    │  │              │  │              │  │                          │    │
│  └──────┬───────┘  └──────┬───────┘  └──────┬───────┘  └────────────┬─────────────┘    │
│         │                 │                 │                        │                   │
│         └─────────────────┴────────┬────────┴────────────────────────┘                   │
│                                    │  REST / gRPC / SSE                                  │
└────────────────────────────────────┼────────────────────────────────────────────────────  ┘
                                     │
┌────────────────────────────────────┼─────────────────────────────────────────────────────┐
│                                    ▼                                                     │
│                        ┌──────────────────────┐                                          │
│                        │   API Gateway        │  Kong / Envoy                            │
│                        │   (Rate Limit, Auth) │                                          │
│                        └──────────┬───────────┘                                          │
│                                   │                                                      │
│         ┌─────────────────────────┼─────────────────────────┐                            │
│         ▼                         ▼                         ▼                            │
│  ┌──────────────┐    ┌────────────────────┐    ┌────────────────────┐                    │
│  │ Auth Service  │    │  Retrieval Service │    │ Dataset Mgmt API   │                   │
│  │ (OAuth2/JWT)  │    │  (Hybrid Search)   │    │ (Versioning/CRUD)  │                   │
│  └──────────────┘    └────────┬───────────┘    └────────────────────┘                    │
│                               │                                                          │
│                    ┌──────────┴──────────┐                                               │
│                    ▼                     ▼                                                │
│         ┌──────────────────┐  ┌──────────────────┐                                      │
│         │  Knowledge Repo  │  │  Hybrid Index     │                                      │
│         │  PostgreSQL +    │  │  pgvector (HNSW)  │                                      │
│         │  pgvector + MinIO│  │  + Full-Text (GIN)│                                      │
│         └──────────────────┘  └──────────────────┘                                      │
│                    ▲                                                                     │
│  FINANCIAL AI KNOWLEDGE PLATFORM (Part I)                                                │
│                    │                                                                     │
│  ┌─────────────────┴────────────────────────────────────────────────────────────────┐    │
│  │                    FINANCIAL PROCESSING PIPELINE                                  │    │
│  │                                                                                   │    │
│  │  Connector → Ingestion → Validation → Normalization → PII Detection               │    │
│  │      → Parsing → Cleaning → Metadata Extraction → Entity Extraction               │    │
│  │          → Chunking → Embedding → Indexing → Knowledge Repository                 │    │
│  │                                                                                   │    │
│  │  Orchestrated via Kafka topics  │  Workers scale via KEDA                         │    │
│  └───────────────────────────────────────────────────────────────────────────────────┘    │
│                    ▲                                                                     │
│  ┌─────────────────┴────────────────────────────────────────────────────────────────┐    │
│  │                         DATA SOURCES                                              │    │
│  │  Core Banking │ Transactions │ KYC │ SharePoint │ Regulations │ Bloomberg         │    │
│  └───────────────────────────────────────────────────────────────────────────────────┘    │
└──────────────────────────────────────────────────────────────────────────────────────────┘
```

**Key Architectural Boundaries:**

| Boundary | Enforcement Mechanism |
|---|---|
| Applications ↔ Platform | Applications may only call Platform REST APIs. No direct DB access. Gateway validates JWT scopes. |
| Platform ↔ Data Sources | Connectors encapsulate all external integrations. Pipeline stages communicate via Kafka only. |
| Service ↔ Service | Internal services use mTLS. Service mesh (Istio) enforces network policies. |

---

## 3. Part I — Financial AI Knowledge Platform

The Knowledge Platform is the reusable AI infrastructure layer. It is designed to be **completely application-agnostic**:

- It **never** generates reports.
- It **never** performs investigations.
- It **never** recommends business actions.
- It **never** contains domain-specific reasoning or decision logic.

Its sole responsibility is to **build and serve trusted financial knowledge** — structured, validated, embedded, indexed, and retrievable via APIs.

**Inspiration & Design Rationale:**

| Reference System | What We Borrow |
|---|---|
| NVIDIA AI Data Platform | GPU-accelerated embedding pipelines, high-throughput data processing |
| Databricks | Lakehouse pattern — unified storage for structured + unstructured data, dataset versioning |
| Snowflake | Separation of compute and storage, per-tenant isolation, metadata-driven governance |
| Palantir Foundry | Knowledge graph construction, entity resolution, lineage tracking |

---

## 4. Knowledge Categories

The platform ingests and manages three categories of knowledge. Each category has distinct ingestion patterns, validation rules, update frequencies, and access controls.

### 4.1 Operational Banking Data

| Data Type | Source System | Ingestion Pattern | Volume Estimate | Update Frequency |
|---|---|---|---|---|
| Core Banking Records | Core Banking System (CBS) | CDC via Debezium → Kafka | ~10M records/day | Real-time |
| Transactions | Payment Gateway / CBS | Streaming via Kafka | ~50M txns/day | Real-time |
| Customer Profiles | CRM / CBS | Batch + CDC | ~5M profiles | Daily batch + real-time updates |
| Accounts | CBS | CDC | ~10M accounts | Real-time |
| Cards | Card Management System | Batch API | ~8M cards | Daily |
| Merchants | Acquirer Platform | Batch API | ~2M merchants | Weekly |
| Loans | Loan Origination System | Batch | ~1M active loans | Daily |
| Credit Reports | Credit Bureau API | On-demand pull | ~10K/day | On-demand |
| KYC Records | KYC/AML System | Batch + event | ~5M records | Event-driven |
| AML Cases | AML System | Event-driven | ~500 cases/day | Real-time |
| Fraud Investigations | Fraud Management System | Event-driven | ~200 cases/day | Real-time |
| Customer Support Tickets | Ticketing System (Zendesk/JIRA) | Webhook + batch | ~5K tickets/day | Real-time |

### 4.2 Enterprise Knowledge

| Data Type | Source System | Format | Volume Estimate | Update Frequency |
|---|---|---|---|---|
| Policies | SharePoint / Confluence | PDF, DOCX | ~2K documents | Monthly |
| Standard Operating Procedures | Wiki / SharePoint | HTML, PDF | ~5K documents | Quarterly |
| Internal Wiki | Confluence / Notion | HTML, Markdown | ~10K pages | Weekly |
| Architecture Documents | Git Repos / Confluence | Markdown, PDF | ~500 documents | Monthly |
| Product Documents | Product Management Tools | PDF, DOCX | ~1K documents | Quarterly |
| API Documentation | OpenAPI Specs / Swagger | JSON, YAML | ~200 specs | Per-deployment |
| Compliance Manuals | Compliance Department | PDF | ~100 documents | Annually |
| Risk Procedures | Risk Department | PDF, DOCX | ~300 documents | Semi-annually |
| Audit Documents | Internal Audit | PDF | ~1K documents/year | Quarterly |

### 4.3 External Financial Knowledge

| Data Type | Source | Format | Volume Estimate | Update Frequency |
|---|---|---|---|---|
| Central Bank Regulations | Bank of Thailand / Fed / ECB APIs | PDF, HTML | ~500 documents/year | Event-driven |
| Government Regulations | Government Gazette APIs | PDF, HTML | ~200 documents/year | Event-driven |
| FATF Guidance | FATF Website / API | PDF | ~50 documents/year | Quarterly |
| OFAC Sanctions Lists | OFAC SDN API | CSV, XML | ~15K entities | Daily |
| Financial News | Bloomberg / Reuters / RSS | JSON, HTML | ~10K articles/day | Real-time |
| Exchange Rates | Central Bank / Bloomberg | JSON | ~200 currency pairs | Every 15 minutes |
| Economic Indicators | World Bank / IMF APIs | JSON, CSV | ~500 indicators | Monthly |
| Public Company Filings | SEC EDGAR / SET | PDF, XBRL | ~50K filings/year | Daily |
| Industry Reports | Research Providers | PDF | ~200 reports/year | Monthly |

---

## 5. Platform Components

### 5.1 Connector Service

**Responsibility:** Encapsulates all integrations with external data sources. Each connector is a pluggable adapter that normalizes source-specific protocols into a common internal event format.

**Design:**

```
┌─────────────────────────────────────────────────────────────┐
│                     Connector Service                        │
│                                                              │
│  ┌──────────────┐  ┌──────────────┐  ┌──────────────┐      │
│  │  CDC Adapter  │  │  REST Adapter│  │  SFTP Adapter│      │
│  │  (Debezium)   │  │  (HTTP Poll) │  │  (File Pull) │      │
│  └──────┬───────┘  └──────┬───────┘  └──────┬───────┘      │
│         │                 │                 │                │
│         └─────────────────┼─────────────────┘                │
│                           ▼                                  │
│               ┌───────────────────────┐                      │
│               │  Connector Framework  │                      │
│               │  - Auth management    │                      │
│               │  - Rate limiting      │                      │
│               │  - Retry with backoff │                      │
│               │  - State checkpointing│                      │
│               └───────────┬───────────┘                      │
│                           ▼                                  │
│               ┌───────────────────────┐                      │
│               │  Kafka Producer       │                      │
│               │  Topic: raw.data.*    │                      │
│               └───────────────────────┘                      │
└─────────────────────────────────────────────────────────────┘
```

**Input:** External system credentials, sync configuration, schedule.
**Output:** `RawDataEvent` published to Kafka topic `finai.raw.data.ingested`.
**Error Handling:** Exponential backoff (1s, 2s, 4s, 8s, max 60s). After 5 failed attempts, publishes to `finai.connector.dlq` and raises a `ConnectorFailure` alert.
**Scaling:** Horizontally — one connector instance per source system. Stateful checkpointing in Redis ensures exactly-once delivery semantics.

**Technology Choice:** Custom Python framework over off-the-shelf (e.g., Airbyte) because financial data connectors require custom authentication flows (mTLS, HSM-signed tokens) and fine-grained PII handling that generic connectors do not support.

### 5.2 Scheduler

**Responsibility:** Manages cron-based and event-triggered schedules for batch connectors. Ensures jobs are idempotent, deduplicated, and auditable.

**Design:**
- Built on APScheduler with PostgreSQL job store for durability.
- Leader election via PostgreSQL advisory locks to prevent duplicate executions in multi-replica deployments.
- Each job has a unique `job_id` (e.g., `connector.ofac_sanctions.daily`), a cron expression, and a maximum allowed runtime.
- If a job exceeds its maximum runtime, the Scheduler kills it and publishes a `SchedulerJobTimeout` event.

**Input:** Job definitions (YAML configuration).
**Output:** Triggers connector sync via internal REST call or Kafka command event.
**Error Handling:** Missed jobs are detected and back-filled on startup. Jobs are idempotent — re-running a sync for the same date range produces the same result.

### 5.3 Data Ingestion Service

**Responsibility:** Consumes raw data events from Kafka, buffers them, assigns processing metadata (ingestion timestamp, batch ID, source ID), and forwards them to the Validation stage.

**Input:** `RawDataEvent` from `finai.raw.data.ingested`.
**Output:** `IngestEvent` to `finai.data.ingested`.
**Design Details:**
- Assigns a globally unique `document_id` (UUIDv7 for time-ordered sorting).
- Attaches lineage metadata: `source_system`, `connector_id`, `ingestion_timestamp`, `batch_id`.
- Performs deduplication using a Redis-backed Bloom filter keyed on content hash (SHA-256).
- Publishes intake metrics: documents/second, bytes ingested, duplicate rate.

### 5.4 Validation Service

**Responsibility:** Enforces schema validation, data quality checks, and business rule validation before data enters the processing pipeline.

**Validation Rules:**

| Rule Type | Example | Action on Failure |
|---|---|---|
| Schema validation | Transaction must have `amount`, `currency`, `timestamp` | Reject → DLQ |
| Data type check | `amount` must be numeric, `timestamp` must be ISO 8601 | Reject → DLQ |
| Referential integrity | `customer_id` must exist in Customer collection | Flag for review |
| Completeness | PDF document must have > 100 bytes of extractable text | Reject → DLQ |
| Freshness | Document `last_modified` must be within expected range | Flag for review |

**Input:** `IngestEvent` from `finai.data.ingested`.
**Output:** `ValidatedEvent` to `finai.data.validated` (on success) or `finai.validation.dlq` (on failure).
**Technology:** Pydantic models for schema validation, custom validators for business rules.

### 5.5 PII Detection Service

**Responsibility:** Scans all text content for Personally Identifiable Information and applies masking or tokenization before the data proceeds to parsing, embedding, or storage.

**Detection Capabilities:**

| PII Type | Detection Method | Masking Strategy |
|---|---|---|
| National ID / SSN | Regex + NER (Presidio) | SHA-256 tokenization |
| Bank Account Numbers | Regex (IBAN, local formats) | Partial masking (`****1234`) |
| Phone Numbers | Regex + libphonenumber | Full masking (`[PHONE]`) |
| Email Addresses | Regex | Domain-preserving mask (`u***@domain.com`) |
| Person Names | NER (spaCy + custom financial model) | Replace with `[PERSON]` |
| Physical Addresses | NER | Replace with `[ADDRESS]` |

**Design:**
- Built on Microsoft Presidio with custom recognizers for financial-domain PII (Thai national IDs, SWIFT codes).
- Runs as a stateless gRPC service for low-latency inline processing.
- Original PII values are stored encrypted in a separate PII vault (PostgreSQL with column-level encryption) accessible only by authorized services.
- Every masking operation is logged to the audit trail with the `document_id`, PII type detected, and masking strategy applied.

**Input:** `ValidatedEvent` (raw text content).
**Output:** `PIISanitizedEvent` (masked text + PII detection report).
**Error Handling:** If PII detection confidence is below threshold (< 0.7), the document is flagged for human review rather than auto-masked.

### 5.6 Parser Service

**Responsibility:** Extracts structured text from diverse document formats.

**Supported Formats:**

| Format | Parser | Notes |
|---|---|---|
| PDF | PyMuPDF (fitz) + Tesseract OCR fallback | OCR triggered when extractable text < 50 chars/page |
| DOCX | python-docx | Preserves heading structure |
| HTML | BeautifulSoup + readability-lxml | Strips navigation, ads, boilerplate |
| CSV / Excel | pandas | Converts to row-level text representations |
| JSON / XML | Custom parsers | Schema-aware extraction |
| Markdown | markdown-it-py | Preserves structure for chunking |
| XBRL | Arelle | Financial statement extraction |

**Input:** `PIISanitizedEvent` (masked raw content + binary file reference from MinIO).
**Output:** `ParsedEvent` (extracted plain text with structural markers: `[HEADING]`, `[TABLE]`, `[LIST]`).
**Error Handling:** Unparseable documents are sent to `finai.parser.dlq` with the error details. A weekly report of DLQ documents is generated for operations review.

### 5.7 Data Cleaning Service

**Responsibility:** Normalizes extracted text to ensure consistency and quality across all downstream processing.

**Cleaning Operations:**
1. **Unicode normalization** (NFC form).
2. **Whitespace normalization** — collapse multiple spaces/newlines.
3. **OCR artifact removal** — fix common OCR errors using a financial-domain dictionary.
4. **Boilerplate removal** — strip headers, footers, page numbers, watermarks.
5. **Table reconstruction** — convert fragmented table text back into structured representations.
6. **Language detection** — tag document language (ISO 639-1) for multilingual embedding.
7. **Encoding standardization** — convert all text to UTF-8.

**Input:** `ParsedEvent`.
**Output:** `CleanedEvent` (clean text with quality score 0.0–1.0).

### 5.8 Metadata Extraction Service

**Responsibility:** Enriches every document with structured metadata that enables filtered retrieval.

**Metadata Schema:**

```json
{
  "document_id": "018f5c9a-7b3e-7d01-8c4a-2f1e3a4b5c6d",
  "source_system": "sharepoint",
  "document_type": "policy",
  "domain": "compliance",
  "department": "risk_management",
  "language": "en",
  "created_date": "2025-03-15",
  "last_modified": "2026-01-10",
  "author": "[PERSON]",
  "version": "3.2",
  "classification": "internal",
  "keywords": ["aml", "transaction_monitoring", "suspicious_activity"],
  "jurisdiction": "TH",
  "regulatory_body": "BOT",
  "confidence_score": 0.92
}
```

**Extraction Methods:**
- **Rule-based:** Regex patterns for dates, version numbers, document IDs.
- **LLM-based:** GPT-4o-mini for document type classification and keyword extraction (batched, async).
- **Lookup tables:** Map source systems to department/domain using configuration.

**Input:** `CleanedEvent`.
**Output:** `MetadataEnrichedEvent` (text + metadata JSONB).

### 5.9 Financial Entity Extraction Service

**Responsibility:** Identifies and normalizes financial entities within text using NER models trained on financial corpora.

**Extracted Entities:**

| Entity Type | Examples | Normalization |
|---|---|---|
| Currency | "USD", "US dollars", "฿" | ISO 4217 code |
| Amount | "$1.2M", "1,200,000 baht" | Numeric + currency code |
| Ticker | "AAPL", "SET:KBANK" | Exchange:Ticker format |
| Organization | "Bank of Thailand", "Goldman Sachs" | Canonical name via knowledge graph |
| Regulation Reference | "Basel III Pillar 2", "BOT Circular 15/2565" | Structured reference ID |
| Date/Period | "Q3 2025", "fiscal year 2024" | ISO 8601 date range |
| Risk Category | "credit risk", "operational risk" | Controlled vocabulary |
| Financial Instrument | "10Y Treasury Bond", "FX Forward" | Instrument type + attributes |

**Technology:** Fine-tuned spaCy NER model + rule-based post-processing for normalization. Evaluated quarterly on a golden dataset of 5K annotated financial documents.

**Input:** `MetadataEnrichedEvent`.
**Output:** `EntityEnrichedEvent` (text + metadata + extracted entities array).

### 5.10 Chunking Service

**Responsibility:** Splits large documents into semantically coherent, overlapping chunks optimized for embedding and retrieval.

**Chunking Strategies:**

| Strategy | When Used | Parameters |
|---|---|---|
| Recursive Character | Default for prose documents | `chunk_size=1024`, `overlap=128` |
| Semantic Chunking | For long-form policy documents | Embedding similarity threshold `0.75` |
| Heading-based | For structured documents (SOPs, manuals) | Split on `H1`/`H2` boundaries |
| Row-level | For tabular data (transactions, accounts) | One chunk per row/record |
| Sliding Window | For financial news articles | `window=512`, `stride=256` |

**Design Decisions:**
- Chunk size of 1024 tokens chosen based on retrieval benchmarks — balances precision (smaller chunks) vs. context (larger chunks). Evaluated on internal financial QA dataset showing optimal F1 at 1024 tokens with 128-token overlap.
- Each chunk inherits its parent document's metadata plus chunk-specific metadata (`chunk_index`, `parent_document_id`, `heading_path`).
- Chunks maintain backward/forward references to adjacent chunks for context expansion during retrieval.

**Input:** `EntityEnrichedEvent`.
**Output:** `ChunkedEvent` (array of chunks, each with metadata + entity annotations).

### 5.11 Embedding Service

**Responsibility:** Converts text chunks into dense vector representations for semantic search.

**Model Configuration:**

| Model | Dimensions | Use Case | Latency | Cost |
|---|---|---|---|---|
| `text-embedding-3-large` (OpenAI) | 3072 | Primary embedding model | ~50ms/chunk | $0.13/1M tokens |
| `text-embedding-3-small` (OpenAI) | 1536 | Fallback on rate limits | ~30ms/chunk | $0.02/1M tokens |
| Local model (future) | 1024 | PII-sensitive data that cannot leave the network | ~20ms/chunk (GPU) | Infrastructure cost |

**Design:**
- Batched processing: chunks are batched (up to 2048 tokens per request, max 100 chunks per batch) to maximize throughput.
- Async queue: uses `asyncio` + `httpx` with a semaphore (max 50 concurrent requests) to stay within OpenAI rate limits.
- Caching: embedding results are cached in Redis (key: SHA-256 of chunk text, TTL: 30 days). Cache hit rate target: > 40% for regulatory documents that rarely change.
- Idempotency: re-embedding the same chunk text produces the same vector (deterministic model).

**Input:** `ChunkedEvent` (array of text chunks).
**Output:** `EmbeddingGeneratedEvent` (array of chunks + vectors).
**Error Handling:** On OpenAI API rate limit (429), automatic fallback to `text-embedding-3-small`. On total API failure, messages are re-queued with exponential backoff.

### 5.12 Indexing Service

**Responsibility:** Persists embedded chunks into the Knowledge Repository and maintains hybrid search indices.

**Index Types:**

| Index | Technology | Purpose | Configuration |
|---|---|---|---|
| Vector (ANN) | pgvector HNSW | Semantic similarity search | `m=16`, `ef_construction=200`, `ef_search=100` |
| Full-text | PostgreSQL GIN + TSVECTOR | Exact keyword matching, BM25 ranking | English + Thai dictionaries |
| Metadata | PostgreSQL B-Tree + GIN | Filtered queries on structured metadata | Composite index on `(domain, document_type, created_date)` |
| Entity | PostgreSQL GIN (JSONB) | Entity-based retrieval | GIN index on `entities` JSONB array |

**Input:** `EmbeddingGeneratedEvent`.
**Output:** Persisted to PostgreSQL; publishes `KnowledgeIndexedEvent`.

### 5.13 Retrieval Service

**Responsibility:** Provides a unified search API for downstream applications supporting semantic, keyword, hybrid, and metadata-filtered queries.

**API Contract:**

```
POST /api/v1/retrieve
Authorization: Bearer <jwt>

Request:
{
  "query": "What are the AML reporting thresholds for cash transactions?",
  "top_k": 10,
  "search_mode": "hybrid",        // "semantic" | "keyword" | "hybrid"
  "rerank": true,
  "filters": {
    "domain": ["compliance", "regulations"],
    "document_type": ["policy", "regulation"],
    "jurisdiction": "TH",
    "date_range": { "from": "2025-01-01", "to": "2026-07-01" }
  },
  "include_metadata": true,
  "include_entities": true
}

Response:
{
  "query_id": "q-018f5c9a...",
  "results": [
    {
      "chunk_id": "c-018f5c9b...",
      "content": "Cash transactions exceeding THB 2,000,000...",
      "score": 0.94,
      "metadata": { "document_type": "regulation", "source": "BOT", ... },
      "entities": [{ "type": "amount", "value": "2000000", "currency": "THB" }],
      "parent_document_id": "d-018f5c9a...",
      "chunk_index": 3,
      "adjacent_chunks": ["c-018f5c9a...", "c-018f5c9c..."]
    }
  ],
  "search_metadata": {
    "total_candidates": 1542,
    "vector_search_time_ms": 12,
    "keyword_search_time_ms": 8,
    "rerank_time_ms": 45,
    "total_time_ms": 78
  }
}
```

### 5.14 Hybrid Search Service

**Responsibility:** Combines dense vector search with sparse keyword search using Reciprocal Rank Fusion (RRF) and applies neural reranking for optimal relevance.

**Fusion Algorithm (RRF):**
```
RRF_score(d) = Σ  1 / (k + rank_i(d))
               i∈{vector, keyword}
```
Where `k = 60` (standard RRF constant). Documents are first retrieved from both vector and keyword indices (top 100 each), then fused and sorted by combined RRF score, then the top 20 are passed to the reranker.

**Reranker:** Cohere Rerank API (`rerank-english-v3.0`). Cross-encoder that re-scores query-document pairs with deep semantic understanding. Adds ~40ms latency but improves NDCG@10 by ~15% over RRF alone (measured on internal financial QA benchmark).

**Alternative Considered:** Self-hosted cross-encoder (ms-marco-MiniLM-L-6-v2). Rejected because Cohere's model shows significantly better performance on financial domain text (+8% NDCG@10) and eliminates GPU infrastructure for reranking.

### 5.15 Evaluation Service

**Responsibility:** Continuously measures the quality of the retrieval pipeline and knowledge base using automated evaluation frameworks.

**Metrics:**

| Metric | Framework | Target | Measurement Frequency |
|---|---|---|---|
| Context Precision | Ragas | > 0.85 | Daily (on golden dataset) |
| Context Recall | Ragas | > 0.80 | Daily |
| Faithfulness | Ragas | > 0.90 | Per-application, weekly |
| Answer Relevance | Ragas | > 0.85 | Per-application, weekly |
| NDCG@10 | Custom | > 0.75 | Daily |
| MRR (Mean Reciprocal Rank) | Custom | > 0.80 | Daily |
| Embedding Drift | Custom | < 0.05 cosine distance | Weekly |

**Golden Dataset:** A curated set of 500 financial QA pairs (query + expected retrieved documents) maintained by the AI team. Updated quarterly. Stored in the Dataset Management system with version tracking.

### 5.16 Dataset Management

**Responsibility:** Provides versioned snapshots of the knowledge base for reproducibility, evaluation, and auditing.

**Versioning Scheme:**
- Each dataset version is identified by a semantic version: `v{major}.{minor}.{patch}`.
- **Major:** Schema change or new knowledge category added.
- **Minor:** Significant data refresh (e.g., quarterly regulation update).
- **Patch:** Incremental daily updates.
- Snapshots are implemented as PostgreSQL savepoints + MinIO object versioning.
- Lineage tracking: every chunk can be traced back to its source document, connector, and ingestion batch.

**API:**
```
GET  /api/v1/datasets                    # List all versions
GET  /api/v1/datasets/{version}          # Get version metadata
POST /api/v1/datasets/snapshot           # Create new snapshot
GET  /api/v1/datasets/{version}/diff/{other_version}  # Compare versions
```

---

## 6. Financial Processing Pipeline

```
┌──────────┐   ┌───────────┐   ┌────────────┐   ┌───────────────┐   ┌───────────────┐
│  Data     │──>│ Connector │──>│ Ingestion  │──>│  Validation   │──>│ Normalization │
│  Source   │   │           │   │            │   │               │   │               │
└──────────┘   └───────────┘   └────────────┘   └───────────────┘   └───────────────┘
                                                                            │
    ┌───────────────────────────────────────────────────────────────────────┘
    │
    ▼
┌───────────────┐   ┌───────────┐   ┌───────────┐   ┌──────────────────┐
│ PII Detection │──>│  Parsing  │──>│ Cleaning  │──>│ Metadata         │
│               │   │           │   │           │   │ Extraction       │
└───────────────┘   └───────────┘   └───────────┘   └──────────────────┘
                                                            │
    ┌───────────────────────────────────────────────────────┘
    │
    ▼
┌──────────────────┐   ┌───────────┐   ┌───────────┐   ┌───────────────┐
│ Financial Entity │──>│ Chunking  │──>│ Embedding │──>│ Hybrid Index  │
│ Extraction       │   │           │   │           │   │               │
└──────────────────┘   └───────────┘   └───────────┘   └───────────────┘
                                                               │
    ┌──────────────────────────────────────────────────────────┘
    │
    ▼
┌───────────────────┐        ┌───────────────┐
│ Knowledge         │<──────>│ Retrieval API │<──── AI Applications
│ Repository        │        │               │
└───────────────────┘        └───────────────┘
```

### Stage-by-Stage Specification

**Stage 1: Data Source → Connector**
The Connector Service pulls data from external systems using source-specific adapters (CDC, REST polling, SFTP, webhook). Each adapter implements the `ConnectorInterface` (methods: `connect()`, `fetch()`, `checkpoint()`, `healthcheck()`). The connector maintains a watermark (last-fetched timestamp or offset) in Redis so that subsequent syncs are incremental. Raw data is published as-is to Kafka — no transformation occurs at this stage.

**Stage 2: Connector → Ingestion**
The Ingestion Service consumes raw events, assigns a `document_id` (UUIDv7), attaches lineage metadata, and performs content-hash deduplication. Duplicate documents (same SHA-256 hash) are silently dropped with a counter metric incremented. New documents are forwarded to Validation.

**Stage 3: Ingestion → Validation**
The Validation Service applies schema checks (Pydantic models), data type validation, completeness checks, and freshness checks. Documents that fail hard validation rules (missing required fields, unparseable content) are routed to the DLQ. Documents that fail soft rules (minor completeness issues) are flagged but allowed through.

**Stage 4: Validation → Normalization**
The Normalization stage standardizes data formats: dates to ISO 8601, currencies to ISO 4217, amounts to decimal representation, text encoding to UTF-8 NFC. This ensures all downstream stages work with consistent data formats regardless of source system quirks.

**Stage 5: Normalization → PII Detection**
Every text field is scanned by the PII Detection Service (Microsoft Presidio + custom financial recognizers). Detected PII is masked in the document text. Original PII values are encrypted and stored in the PII Vault. A PII detection report is attached to the event metadata.

**Stage 6: PII Detection → Parsing**
The Parser Service extracts structured text from binary formats (PDF, DOCX, HTML, XBRL). It preserves document structure (headings, tables, lists) as structural markers that inform the Chunking stage. OCR is applied to scanned PDFs when text extraction yields insufficient content.

**Stage 7: Parsing → Cleaning**
The Cleaning Service normalizes whitespace, removes boilerplate (headers, footers, watermarks), fixes OCR artifacts using a financial-domain dictionary, and detects the document language. Each cleaned document receives a quality score (0.0–1.0) — documents scoring below 0.3 are flagged for manual review.

**Stage 8: Cleaning → Metadata Extraction**
The Metadata Extraction Service enriches each document with structured metadata (document type, domain, department, jurisdiction, dates, keywords). Uses a combination of rule-based extraction (regex) and LLM-based classification (GPT-4o-mini, batched).

**Stage 9: Metadata Extraction → Financial Entity Extraction**
The Financial Entity Extraction Service runs NER to identify financial entities (currencies, amounts, tickers, organizations, regulations, dates, risk categories). Entities are normalized to canonical forms using lookup tables and knowledge graphs.

**Stage 10: Entity Extraction → Chunking**
The Chunking Service splits documents into retrieval-optimized chunks. Strategy is selected based on document type (see §5.10). Each chunk inherits parent metadata and entity annotations. Adjacent chunk references are maintained for context expansion.

**Stage 11: Chunking → Embedding**
The Embedding Service converts each chunk's text into a dense vector (3072 dimensions, `text-embedding-3-large`). Batched and cached in Redis. Fallback to smaller model on rate limits.

**Stage 12: Embedding → Hybrid Index → Knowledge Repository**
The Indexing Service persists chunks (text + metadata + entities + vectors) into PostgreSQL/pgvector. HNSW, GIN, and B-Tree indices are maintained. A `KnowledgeIndexedEvent` is published, enabling downstream consumers (e.g., Evaluation Service) to react.

**Inter-Stage Error Handling:**

| Failure | Handling |
|---|---|
| Stage crashes mid-processing | Kafka consumer offset is not committed. Message is redelivered on restart. |
| Transient API failure (e.g., OpenAI 429) | Exponential backoff retry (3 attempts). Then re-queue with delay. |
| Permanent parsing failure | Route to stage-specific DLQ. Alert ops team. |
| PII detection uncertainty | Flag document for human review. Do not proceed until resolved. |
| Quality score below threshold | Park in review queue. Ops team manually approves or rejects. |

---

## 7. Knowledge Repository

### 7.1 Logical Collections

| Collection | Content | Primary Source | Estimated Size |
|---|---|---|---|
| `transactions` | Structured transaction records | Core Banking, Payment Gateway | ~500M chunks |
| `customers` | Customer profiles, demographics | CRM, CBS | ~5M chunks |
| `merchants` | Merchant profiles, risk scores | Acquirer Platform | ~2M chunks |
| `fraud_cases` | Fraud investigation records, evidence | Fraud Management System | ~100K chunks |
| `credit_reports` | Credit bureau reports, scores | Credit Bureau API | ~500K chunks |
| `policies` | Internal policies, compliance docs | SharePoint, Confluence | ~50K chunks |
| `regulations` | External regulations, circulars | Central Bank, Government | ~30K chunks |
| `sop` | Standard operating procedures | Wiki, SharePoint | ~80K chunks |
| `financial_news` | Market news, analysis | Bloomberg, Reuters | ~10M chunks |
| `support_tickets` | Customer support interactions | Zendesk, JIRA | ~2M chunks |
| `audit_logs` | Internal audit findings, reports | Internal Audit | ~20K chunks |
| `architecture_docs` | System architecture, API docs | Git Repos, Confluence | ~10K chunks |

### 7.2 Metadata Schema

All chunks share a common metadata schema stored as JSONB in PostgreSQL:

```sql
CREATE TABLE knowledge_chunks (
    id              UUID PRIMARY KEY DEFAULT gen_random_uuid(),
    collection      VARCHAR(64) NOT NULL,
    content         TEXT NOT NULL,
    embedding       VECTOR(3072),
    content_tsvector TSVECTOR GENERATED ALWAYS AS (to_tsvector('english', content)) STORED,

    -- Metadata (JSONB for flexible schema)
    metadata        JSONB NOT NULL DEFAULT '{}',

    -- Entities (JSONB array)
    entities        JSONB NOT NULL DEFAULT '[]',

    -- Lineage
    parent_document_id  UUID NOT NULL,
    chunk_index         INTEGER NOT NULL,
    source_system       VARCHAR(128) NOT NULL,
    connector_id        VARCHAR(128) NOT NULL,
    batch_id            UUID,

    -- Chunk relationships
    prev_chunk_id   UUID REFERENCES knowledge_chunks(id),
    next_chunk_id   UUID REFERENCES knowledge_chunks(id),

    -- Audit
    created_at      TIMESTAMPTZ NOT NULL DEFAULT NOW(),
    updated_at      TIMESTAMPTZ NOT NULL DEFAULT NOW(),
    version         INTEGER NOT NULL DEFAULT 1,
    is_active       BOOLEAN NOT NULL DEFAULT TRUE
);
```

### 7.3 Indexing Strategy

```sql
-- Vector index (HNSW) for semantic search
CREATE INDEX idx_chunks_embedding ON knowledge_chunks
    USING hnsw (embedding vector_cosine_ops)
    WITH (m = 16, ef_construction = 200);

-- Full-text search index
CREATE INDEX idx_chunks_fts ON knowledge_chunks
    USING gin (content_tsvector);

-- Metadata filtering indices
CREATE INDEX idx_chunks_collection ON knowledge_chunks (collection);
CREATE INDEX idx_chunks_domain ON knowledge_chunks ((metadata->>'domain'));
CREATE INDEX idx_chunks_doc_type ON knowledge_chunks ((metadata->>'document_type'));
CREATE INDEX idx_chunks_created ON knowledge_chunks (created_at);
CREATE INDEX idx_chunks_metadata_gin ON knowledge_chunks USING gin (metadata jsonb_path_ops);

-- Entity search index
CREATE INDEX idx_chunks_entities ON knowledge_chunks USING gin (entities jsonb_path_ops);

-- Composite index for common query pattern
CREATE INDEX idx_chunks_collection_domain_date ON knowledge_chunks
    (collection, (metadata->>'domain'), created_at DESC);
```

### 7.4 Metadata Taxonomy

| Field | Values (Controlled Vocabulary) | Required |
|---|---|---|
| `domain` | `banking`, `compliance`, `risk`, `aml`, `fraud`, `credit`, `support`, `operations` | Yes |
| `document_type` | `policy`, `regulation`, `sop`, `report`, `circular`, `news`, `ticket`, `investigation`, `profile` | Yes |
| `classification` | `public`, `internal`, `confidential`, `restricted` | Yes |
| `jurisdiction` | ISO 3166-1 alpha-2 codes (`TH`, `US`, `SG`, etc.) | If applicable |
| `language` | ISO 639-1 codes (`en`, `th`, etc.) | Yes |

### 7.5 Partitioning Strategy

```sql
-- Partition by collection for data isolation and query performance
CREATE TABLE knowledge_chunks (
    ...
) PARTITION BY LIST (collection);

CREATE TABLE knowledge_chunks_transactions PARTITION OF knowledge_chunks
    FOR VALUES IN ('transactions');
CREATE TABLE knowledge_chunks_customers PARTITION OF knowledge_chunks
    FOR VALUES IN ('customers');
CREATE TABLE knowledge_chunks_regulations PARTITION OF knowledge_chunks
    FOR VALUES IN ('regulations');
-- ... one partition per collection

-- Sub-partition high-volume collections by date
CREATE TABLE knowledge_chunks_transactions PARTITION OF knowledge_chunks
    FOR VALUES IN ('transactions')
    PARTITION BY RANGE (created_at);

CREATE TABLE knowledge_chunks_transactions_2026_q1 PARTITION OF knowledge_chunks_transactions
    FOR VALUES FROM ('2026-01-01') TO ('2026-04-01');
```

---

## 8. Part II — AI Applications

Applications are independent services that consume the Financial AI Knowledge Platform through its APIs. They are strictly decoupled:

- Applications **MUST NOT** directly access PostgreSQL, pgvector, Redis, MinIO, or Kafka.
- Applications communicate **only** through the Platform's REST APIs (`/api/v1/retrieve`, `/api/v1/datasets`).
- Applications own their own conversation state, workflow state, and user sessions.
- Applications can be added, removed, or replaced without modifying the platform.

**Common Technology Stack for All Applications:**

| Component | Technology |
|---|---|
| Agent Framework | LangGraph |
| API Framework | FastAPI |
| LLM Client | OpenAI SDK (GPT-4o) |
| Retrieval | Platform Retrieval API (RAG) |
| Tool Calling | OpenAI function calling |
| Streaming | Server-Sent Events (SSE) |
| Memory | Redis (short-term) + PostgreSQL (long-term) |
| Human Approval | Async workflow with webhook callbacks |

---

## 9. Application 1 — Fraud Investigation Assistant

### 9.1 Business Problem

Fraud analysts in banking spend 2–4 hours per case manually navigating 5–7 different systems to compile evidence for a single suspicious transaction investigation. They must cross-reference transaction history, customer profiles, KYC records, merchant data, previous fraud cases, AML policies, and regulatory guidelines. This process is slow, error-prone, and does not scale with increasing fraud alert volumes (~200 alerts/day).

### 9.2 Business Workflow

```
┌──────────────────────────────────────────────────────────────────────────────────┐
│                        FRAUD INVESTIGATION WORKFLOW                              │
│                                                                                  │
│  ┌──────────┐    ┌───────────┐    ┌──────────────┐    ┌──────────────────────┐  │
│  │ Fraud    │───>│ Alert     │───>│ AI Agent     │───>│ Draft Investigation  │  │
│  │ Detection│    │ Queue     │    │ Investigation│    │ Report               │  │
│  │ System   │    │           │    │              │    │                      │  │
│  └──────────┘    └───────────┘    └──────────────┘    └──────────┬───────────┘  │
│                                                                  │              │
│  ┌──────────┐    ┌───────────┐    ┌──────────────┐              │              │
│  │ Case     │<───│ Approved/ │<───│ Human Review │<─────────────┘              │
│  │ Closed   │    │ Rejected  │    │ (Analyst)    │                             │
│  └──────────┘    └───────────┘    └──────────────┘                             │
│                                          │                                      │
│                                   ┌──────┴──────┐                               │
│                                   │ Escalation  │ (if agent confidence < 0.7)   │
│                                   │ to Senior   │                               │
│                                   │ Analyst     │                               │
│                                   └─────────────┘                               │
└──────────────────────────────────────────────────────────────────────────────────┘
```

### 9.3 Architecture

```
┌──────────────────────────────────────────────────────────────────┐
│                   Fraud Investigation Service                     │
│                                                                   │
│  ┌────────────────┐                                              │
│  │ FastAPI Router  │  POST /api/v1/investigations/{alert_id}     │
│  │                 │  GET  /api/v1/investigations/{id}/status     │
│  │                 │  GET  /api/v1/investigations/{id}/report     │
│  │                 │  POST /api/v1/investigations/{id}/approve    │
│  └────────┬───────┘                                              │
│           │                                                       │
│  ┌────────▼───────┐     ┌────────────────┐                       │
│  │  LangGraph     │────>│  Tool Router   │                       │
│  │  Workflow      │     │                │                       │
│  │  Engine        │     │  - get_txn_history                     │
│  │                │     │  - get_customer_profile                │
│  │  (Stateful     │     │  - get_kyc_status                     │
│  │   Graph with   │     │  - get_merchant_profile               │
│  │   Checkpoints) │     │  - get_fraud_cases                    │
│  │                │     │  - get_aml_policies                   │
│  └────────────────┘     │  - get_regulations                    │
│                          │  - calculate_risk_score               │
│                          └──────────┬─────┘                      │
│                                     │                             │
│                          ┌──────────▼─────┐                      │
│                          │ Platform       │                      │
│                          │ Retrieval API  │                      │
│                          │ (REST calls)   │                      │
│                          └────────────────┘                      │
└──────────────────────────────────────────────────────────────────┘
```

### 9.4 LangGraph Workflow

```python
# Conceptual LangGraph state and node definitions

class InvestigationState(TypedDict):
    alert_id: str
    transaction: dict | None
    customer_profile: dict | None
    kyc_record: dict | None
    merchant_profile: dict | None
    related_fraud_cases: list[dict]
    aml_policies: list[dict]
    regulations: list[dict]
    evidence_analysis: str | None
    risk_score: float | None
    risk_level: str | None             # "low" | "medium" | "high" | "critical"
    investigation_report: str | None
    human_decision: str | None         # "approved" | "rejected" | "escalated"
    error: str | None
    messages: list[BaseMessage]

# Graph definition
graph = StateGraph(InvestigationState)

graph.add_node("alert_triage", alert_triage_node)
graph.add_node("context_planner", context_planner_node)
graph.add_node("parallel_fetch", parallel_fetch_node)
graph.add_node("evidence_analysis", evidence_analysis_node)
graph.add_node("risk_scoring", risk_scoring_node)
graph.add_node("report_generation", report_generation_node)
graph.add_node("human_review", human_review_node)

graph.add_edge("alert_triage", "context_planner")
graph.add_edge("context_planner", "parallel_fetch")
graph.add_edge("parallel_fetch", "evidence_analysis")
graph.add_edge("evidence_analysis", "risk_scoring")
graph.add_conditional_edges("risk_scoring", route_by_risk_level, {
    "high_confidence": "report_generation",
    "low_confidence": "context_planner",     # Re-fetch with broader context
})
graph.add_edge("report_generation", "human_review")
graph.add_conditional_edges("human_review", route_by_decision, {
    "approved": END,
    "rejected": END,
    "escalated": "context_planner",          # Senior analyst requests more context
})

graph.set_entry_point("alert_triage")
```

**Node Descriptions:**

| Node | Responsibility | LLM Call? | Tools Used |
|---|---|---|---|
| `alert_triage` | Parse alert payload, extract transaction ID, initial classification | No | None |
| `context_planner` | LLM decides which data sources to query based on alert type | Yes (GPT-4o) | None |
| `parallel_fetch` | Execute tool calls in parallel to retrieve context from Platform APIs | No | All retrieval tools |
| `evidence_analysis` | LLM analyzes all retrieved evidence, identifies suspicious patterns | Yes (GPT-4o) | None |
| `risk_scoring` | LLM assigns risk score with confidence level, applies scoring rubric | Yes (GPT-4o) | `calculate_risk_score` |
| `report_generation` | LLM generates structured investigation report | Yes (GPT-4o) | None |
| `human_review` | Pauses workflow. Waits for analyst approval via webhook callback | No | None |

### 9.5 Sequence Diagram

```
Fraud System     API Gateway      Fraud Agent       Platform API       LLM (GPT-4o)     Analyst
    │                │                │                  │                  │               │
    │  Alert Event   │                │                  │                  │               │
    │───────────────>│                │                  │                  │               │
    │                │  POST /investigate                 │                  │               │
    │                │───────────────>│                  │                  │               │
    │                │                │                  │                  │               │
    │                │                │  Plan context     │                  │               │
    │                │                │─────────────────────────────────────>│               │
    │                │                │  "Fetch txn, customer, KYC, merchant"│               │
    │                │                │<─────────────────────────────────────│               │
    │                │                │                  │                  │               │
    │                │                │  GET /retrieve   │                  │               │
    │                │                │  (transactions)  │                  │               │
    │                │                │─────────────────>│                  │               │
    │                │                │  GET /retrieve   │                  │               │
    │                │                │  (customers)     │                  │               │
    │                │                │─────────────────>│  (parallel)      │               │
    │                │                │  GET /retrieve   │                  │               │
    │                │                │  (fraud_cases)   │                  │               │
    │                │                │─────────────────>│                  │               │
    │                │                │  GET /retrieve   │                  │               │
    │                │                │  (policies)      │                  │               │
    │                │                │─────────────────>│                  │               │
    │                │                │                  │                  │               │
    │                │                │  <all results>   │                  │               │
    │                │                │<─────────────────│                  │               │
    │                │                │                  │                  │               │
    │                │                │  Analyze evidence│                  │               │
    │                │                │─────────────────────────────────────>│               │
    │                │                │  Risk assessment │                  │               │
    │                │                │<─────────────────────────────────────│               │
    │                │                │                  │                  │               │
    │                │                │  Generate report │                  │               │
    │                │                │─────────────────────────────────────>│               │
    │                │                │  Investigation report               │               │
    │                │                │<─────────────────────────────────────│               │
    │                │                │                  │                  │               │
    │                │                │  Notify analyst  │                  │               │
    │                │                │─────────────────────────────────────────────────────>│
    │                │                │                  │                  │               │
    │                │                │                  │          Analyst reviews report   │
    │                │                │                  │                  │               │
    │                │                │  POST /approve   │                  │               │
    │                │                │<─────────────────────────────────────────────────────│
    │                │                │                  │                  │               │
    │                │  Investigation │                  │                  │               │
    │                │  complete      │                  │                  │               │
    │                │<───────────────│                  │                  │               │
    │                │                │                  │                  │               │
```

### 9.6 Tool Definitions

```python
tools = [
    {
        "type": "function",
        "function": {
            "name": "get_transaction_history",
            "description": "Retrieve transaction history for a customer or account within a date range.",
            "parameters": {
                "type": "object",
                "properties": {
                    "customer_id": {"type": "string", "description": "Customer ID"},
                    "account_id": {"type": "string", "description": "Account ID (optional)"},
                    "date_from": {"type": "string", "format": "date"},
                    "date_to": {"type": "string", "format": "date"},
                    "min_amount": {"type": "number", "description": "Minimum transaction amount"},
                    "transaction_type": {"type": "string", "enum": ["credit", "debit", "transfer", "all"]}
                },
                "required": ["customer_id", "date_from", "date_to"]
            }
        }
    },
    {
        "type": "function",
        "function": {
            "name": "get_customer_profile",
            "description": "Retrieve comprehensive customer profile including demographics and account summary.",
            "parameters": {
                "type": "object",
                "properties": {
                    "customer_id": {"type": "string"},
                    "include_accounts": {"type": "boolean", "default": True},
                    "include_risk_flags": {"type": "boolean", "default": True}
                },
                "required": ["customer_id"]
            }
        }
    },
    {
        "type": "function",
        "function": {
            "name": "get_kyc_status",
            "description": "Retrieve KYC verification status and document history for a customer.",
            "parameters": {
                "type": "object",
                "properties": {
                    "customer_id": {"type": "string"}
                },
                "required": ["customer_id"]
            }
        }
    },
    {
        "type": "function",
        "function": {
            "name": "get_merchant_profile",
            "description": "Retrieve merchant profile, risk score, and historical fraud rate.",
            "parameters": {
                "type": "object",
                "properties": {
                    "merchant_id": {"type": "string"},
                    "include_fraud_stats": {"type": "boolean", "default": True}
                },
                "required": ["merchant_id"]
            }
        }
    },
    {
        "type": "function",
        "function": {
            "name": "get_related_fraud_cases",
            "description": "Search for previous fraud investigations involving similar patterns, entities, or merchants.",
            "parameters": {
                "type": "object",
                "properties": {
                    "query": {"type": "string", "description": "Natural language description of the fraud pattern"},
                    "customer_id": {"type": "string"},
                    "merchant_id": {"type": "string"},
                    "top_k": {"type": "integer", "default": 5}
                },
                "required": ["query"]
            }
        }
    },
    {
        "type": "function",
        "function": {
            "name": "get_aml_policies",
            "description": "Retrieve relevant AML policies and procedures based on the investigation context.",
            "parameters": {
                "type": "object",
                "properties": {
                    "query": {"type": "string", "description": "Description of the AML scenario"},
                    "jurisdiction": {"type": "string", "description": "ISO country code"},
                    "top_k": {"type": "integer", "default": 5}
                },
                "required": ["query"]
            }
        }
    },
    {
        "type": "function",
        "function": {
            "name": "get_regulations",
            "description": "Retrieve applicable financial regulations for the investigation context.",
            "parameters": {
                "type": "object",
                "properties": {
                    "query": {"type": "string"},
                    "regulatory_body": {"type": "string", "enum": ["BOT", "SEC", "AMLO", "FATF", "OFAC"]},
                    "jurisdiction": {"type": "string"},
                    "top_k": {"type": "integer", "default": 5}
                },
                "required": ["query"]
            }
        }
    },
    {
        "type": "function",
        "function": {
            "name": "calculate_risk_score",
            "description": "Calculate a composite fraud risk score based on multiple risk factors.",
            "parameters": {
                "type": "object",
                "properties": {
                    "transaction_amount": {"type": "number"},
                    "transaction_frequency_zscore": {"type": "number"},
                    "merchant_fraud_rate": {"type": "number"},
                    "customer_tenure_days": {"type": "integer"},
                    "kyc_status": {"type": "string", "enum": ["verified", "pending", "expired", "flagged"]},
                    "previous_fraud_cases": {"type": "integer"},
                    "country_risk_level": {"type": "string", "enum": ["low", "medium", "high"]}
                },
                "required": ["transaction_amount", "merchant_fraud_rate", "kyc_status"]
            }
        }
    }
]
```

### 9.7 Prompt Flow

**System Prompt:**
```
You are a Senior Fraud Investigation Analyst at a major financial institution. You have 15 years
of experience in financial crime investigation, AML compliance, and regulatory reporting.

Your task is to investigate a suspicious transaction alert. You must:

1. Gather all relevant evidence by calling the available tools.
2. Analyze the evidence systematically — look for patterns such as:
   - Unusual transaction amounts relative to customer's normal behavior
   - Geographic inconsistencies (customer location vs. transaction origin)
   - Velocity anomalies (sudden spike in transaction frequency)
   - Merchant risk factors (high-risk merchant category, fraud history)
   - KYC gaps (expired documents, pending verification)
   - Connections to previously flagged entities
3. Assign a risk score (0.0 to 1.0) with justification.
4. Generate a structured investigation report.

CRITICAL RULES:
- Never fabricate evidence. Only cite data returned by tools.
- If data is unavailable, explicitly state "Data not available" — do not guess.
- Always cite the specific source (collection, document_id) for every claim.
- Apply the principle of "suspicious but not conclusive" — flag risks without asserting guilt.
- Reference specific regulatory requirements (e.g., "per BOT Circular 15/2565, Section 4.2").
```

**Context Injection Template:**
```
## Retrieved Evidence

### Transaction History
{transaction_history_results}

### Customer Profile
{customer_profile_results}

### KYC Status
{kyc_status_results}

### Merchant Profile
{merchant_profile_results}

### Related Fraud Cases
{related_fraud_cases_results}

### Applicable AML Policies
{aml_policy_results}

### Applicable Regulations
{regulation_results}

## Investigation Instructions
Based on the evidence above, perform a comprehensive analysis. Structure your response as
a formal investigation report following the template below.
```

### 9.8 Output Report Format

```json
{
  "investigation_id": "INV-2026-07-001234",
  "alert_id": "ALERT-2026-07-005678",
  "timestamp": "2026-07-22T10:30:00Z",
  "analyst_agent": "fraud-investigation-assistant-v2.1",

  "subject": {
    "customer_id": "CUST-001234",
    "customer_name": "[PERSON]",
    "account_id": "ACCT-005678",
    "transaction_id": "TXN-2026-07-098765"
  },

  "risk_assessment": {
    "risk_score": 0.82,
    "risk_level": "high",
    "confidence": 0.88,
    "risk_factors": [
      {
        "factor": "transaction_amount_anomaly",
        "description": "Transaction amount (THB 850,000) is 12.3x the customer's average (THB 69,000)",
        "weight": 0.30,
        "source": "transactions collection, doc_id: d-018f5c9a..."
      },
      {
        "factor": "merchant_risk",
        "description": "Merchant MRC-4521 has a historical fraud rate of 3.2% (industry avg: 0.4%)",
        "weight": 0.25,
        "source": "merchants collection, doc_id: d-018f5c9b..."
      },
      {
        "factor": "kyc_gap",
        "description": "Customer KYC documents expired 45 days ago. Re-verification pending.",
        "weight": 0.20,
        "source": "customers collection, doc_id: d-018f5c9c..."
      },
      {
        "factor": "velocity_anomaly",
        "description": "5 transactions to the same merchant within 2 hours. Normal frequency: 1 per week.",
        "weight": 0.15,
        "source": "transactions collection, doc_id: d-018f5c9a..."
      },
      {
        "factor": "geographic_inconsistency",
        "description": "Customer registered address: Bangkok. Transaction origin: Chiang Rai.",
        "weight": 0.10,
        "source": "transactions collection, doc_id: d-018f5c9a..."
      }
    ]
  },

  "timeline": [
    { "timestamp": "2026-07-22T08:00:00Z", "event": "Customer login from IP 203.154.xx.xx (Chiang Rai)" },
    { "timestamp": "2026-07-22T08:15:00Z", "event": "First transaction: THB 150,000 to MRC-4521" },
    { "timestamp": "2026-07-22T08:32:00Z", "event": "Second transaction: THB 200,000 to MRC-4521" },
    { "timestamp": "2026-07-22T09:01:00Z", "event": "Third transaction: THB 500,000 to MRC-4521" },
    { "timestamp": "2026-07-22T09:15:00Z", "event": "Fraud alert triggered by transaction monitoring" }
  ],

  "regulatory_references": [
    {
      "regulation": "BOT Circular 15/2565 Section 4.2",
      "relevance": "Cash transactions exceeding THB 2,000,000 require CTR filing",
      "source": "regulations collection, doc_id: d-018f5c9d..."
    },
    {
      "regulation": "AMLO Act B.E. 2542 Section 13",
      "relevance": "Suspicious transaction reporting threshold",
      "source": "regulations collection, doc_id: d-018f5c9e..."
    }
  ],

  "narrative_summary": "The investigation reveals a high-risk pattern involving multiple rapid transactions...",

  "recommended_actions": [
    "File Suspicious Transaction Report (STR) with AMLO",
    "Freeze account pending KYC re-verification",
    "Escalate to AML team for enhanced due diligence"
  ],

  "sources_cited": [
    { "collection": "transactions", "document_id": "d-018f5c9a...", "chunk_ids": ["c-001", "c-002"] },
    { "collection": "merchants", "document_id": "d-018f5c9b...", "chunk_ids": ["c-003"] },
    { "collection": "customers", "document_id": "d-018f5c9c...", "chunk_ids": ["c-004"] },
    { "collection": "regulations", "document_id": "d-018f5c9d...", "chunk_ids": ["c-005", "c-006"] }
  ],

  "status": "pending_human_review"
}
```

### 9.9 Evaluation Metrics

| Metric | Target | Measurement Method |
|---|---|---|
| Risk Score Precision | > 0.85 | Compare agent risk scores to analyst-assigned scores (golden dataset of 200 cases) |
| Evidence Completeness | > 0.90 | % of relevant data sources cited vs. expected sources for the alert type |
| Hallucination Rate | < 1% | Manual review of 50 random reports/week; automated check that all citations map to real documents |
| End-to-End Latency | < 15s | P95 latency from alert ingestion to report draft |
| Report Acceptance Rate | > 80% | % of AI-generated reports approved by analysts without significant modifications |
| Regulatory Compliance | 100% | All applicable regulations must be cited; zero missed mandatory references |
| False Positive Rate | < 10% | Approved reports that are later overturned |

---

## 10. Application 2 — Credit Risk Assistant

### 10.1 Business Problem

Credit officers review loan applications by manually assembling data from 4–6 systems: core banking records, credit bureau reports, income documents, repayment history, and collateral valuations. A single credit assessment takes 1–3 days.

### 10.2 AI Workflow

```
┌────────────────┐     ┌────────────────┐     ┌──────────────────┐
│ Loan Application│────>│ Data Gathering │────>│ Financial        │
│ Received        │     │ (Parallel      │     │ Analysis         │
│                 │     │  Tool Calls)   │     │ (Cash Flow,      │
│                 │     │                │     │  Repayment,      │
│                 │     │                │     │  Risk Factors)   │
└────────────────┘     └────────────────┘     └──────────┬───────┘
                                                         │
┌────────────────┐     ┌────────────────┐               │
│ Credit         │<────│ Assessment     │<──────────────┘
│ Committee      │     │ Report         │
│ Review         │     │ Generation     │
└────────────────┘     └────────────────┘
```

### 10.3 Tools

| Tool | Description | Platform API |
|---|---|---|
| `get_customer_financials` | Retrieve income, assets, liabilities | `/retrieve` (collection: `customers`) |
| `get_credit_report` | Pull credit bureau score and history | `/retrieve` (collection: `credit_reports`) |
| `get_repayment_history` | Historical loan repayment records | `/retrieve` (collection: `transactions`) |
| `get_cash_flow_summary` | Monthly cash flow analysis | `/retrieve` (collection: `transactions`) |
| `get_collateral_valuation` | Collateral details and current value | `/retrieve` (collection: `customers`) |
| `get_economic_indicators` | Macro indicators for risk adjustment | `/retrieve` (collection: `financial_news`) |
| `get_credit_policies` | Internal credit risk policies | `/retrieve` (collection: `policies`) |

### 10.4 Output

Structured credit assessment report containing:
- **Financial Summary**: Income/expense ratio, DTI (Debt-to-Income), LTV (Loan-to-Value).
- **Cash Flow Analysis**: 12-month cash flow patterns, seasonality, volatility.
- **Repayment Risk**: Historical repayment behavior score, probability of default estimate.
- **Risk Factors**: Identified risks with severity and mitigation options.
- **Recommendation**: Approve / Conditional Approve / Decline, with justification.

---

## 11. Application 3 — Compliance Assistant

### 11.1 Business Problem

Compliance teams must continuously track regulatory changes across multiple jurisdictions (Bank of Thailand, SEC, AMLO, FATF), compare them against internal policies, identify gaps, and update SOPs accordingly. This is a labor-intensive, error-prone process with severe consequences for non-compliance.

### 11.2 AI Workflow

```
┌──────────────────┐     ┌──────────────────┐     ┌───────────────────┐
│ Regulation Change │────>│ Version Comparison│────>│ Impact Analysis   │
│ Detected          │     │ (Old vs New       │     │ (Which policies   │
│ (Platform event)  │     │  regulation text)  │     │  are affected?)   │
└──────────────────┘     └──────────────────┘     └───────────┬───────┘
                                                               │
┌──────────────────┐     ┌──────────────────┐                 │
│ Compliance       │<────│ Gap Report       │<────────────────┘
│ Team Review      │     │ Generation       │
└──────────────────┘     └──────────────────┘
```

### 11.3 Tools

| Tool | Description | Platform API |
|---|---|---|
| `get_regulation_versions` | Retrieve current and previous versions of a regulation | `/retrieve` + `/datasets/diff` |
| `get_internal_policies` | Retrieve internal policies matching the regulation topic | `/retrieve` (collection: `policies`) |
| `get_sop_documents` | Retrieve SOPs potentially impacted | `/retrieve` (collection: `sop`) |
| `compare_documents` | Semantic diff between two document versions | Custom tool (embedding cosine distance per section) |
| `get_compliance_history` | Past compliance findings and audit results | `/retrieve` (collection: `audit_logs`) |

### 11.4 Output

Compliance gap report containing:
- **Regulatory Change Summary**: What changed, effective date, severity.
- **Affected Internal Policies**: List of policies that reference the changed regulation.
- **Gap Analysis**: Specific sections of internal policy that conflict with the new regulation.
- **Recommended Actions**: Policy updates needed, SOP changes, training requirements.
- **Compliance Timeline**: Deadline for implementation, interim risk exposure.

---

## 12. Application 4 — Customer Support Copilot

### 12.1 Business Problem

Customer support agents handle ~5K tickets/day across diverse topics (account issues, transaction disputes, product inquiries, compliance questions). Agents spend significant time searching internal knowledge bases and policies to provide accurate responses.

### 12.2 AI Workflow

```
┌──────────────────┐     ┌──────────────────┐     ┌───────────────────┐
│ Customer Inquiry │────>│ Context Retrieval│────>│ Response          │
│ (Chat/Ticket)    │     │ (Customer data + │     │ Generation        │
│                  │     │  Knowledge base) │     │ (Streaming SSE)   │
└──────────────────┘     └──────────────────┘     └───────────┬───────┘
                                                               │
                          ┌──────────────────┐                 │
                          │ Agent Reviews    │<────────────────┘
                          │ & Sends Response │
                          └──────────────────┘
```

### 12.3 Tools

| Tool | Description | Platform API |
|---|---|---|
| `get_customer_context` | Customer profile, account summary, recent activity | `/retrieve` (collection: `customers`) |
| `get_recent_transactions` | Last N transactions for context | `/retrieve` (collection: `transactions`) |
| `get_support_history` | Previous tickets from this customer | `/retrieve` (collection: `support_tickets`) |
| `search_knowledge_base` | Search internal wiki, FAQs, product docs | `/retrieve` (collection: `sop`, `policies`) |
| `get_product_policies` | Product-specific policies and eligibility rules | `/retrieve` (collection: `policies`) |

### 12.4 Design Considerations

- **Streaming**: Responses are streamed via SSE for real-time display as the agent types.
- **Semantic Caching**: Common query patterns (e.g., "how to reset PIN") are cached in Redis with a cosine similarity threshold of 0.95. Cache hit target: > 30% of queries.
- **Conversation Memory**: Short-term memory (last 10 messages) in Redis. Long-term memory (customer interaction summaries) in PostgreSQL.
- **Guardrails**: The copilot must never disclose internal policies verbatim to customers, must never provide financial advice, and must flag sensitive topics (complaints, legal threats) for escalation.

---

## 13. Microservices Architecture

```
┌─────────────────────────────────────────────────────────────────────────────────────────┐
│                              SERVICE MESH (Istio / Linkerd)                             │
│                                                                                         │
│  ┌──────────┐  ┌──────────┐  ┌──────────┐  ┌──────────┐  ┌──────────┐  ┌──────────┐  │
│  │ Gateway  │  │  Auth    │  │Connector │  │Knowledge │  │Embedding │  │Retrieval │  │
│  │          │  │          │  │          │  │ Platform │  │          │  │          │  │
│  └──────────┘  └──────────┘  └──────────┘  └──────────┘  └──────────┘  └──────────┘  │
│                                                                                         │
│  ┌──────────┐  ┌──────────┐  ┌──────────┐  ┌──────────┐  ┌──────────┐  ┌──────────┐  │
│  │Metadata  │  │Evaluation│  │  Agent   │  │  Report  │  │Notificat.│  │Monitoring│  │
│  │          │  │          │  │          │  │          │  │          │  │          │  │
│  └──────────┘  └──────────┘  └──────────┘  └──────────┘  └──────────┘  └──────────┘  │
│                                                                                         │
│  ┌──────────┐                                                                           │
│  │ Worker   │                                                                           │
│  │          │                                                                           │
│  └──────────┘                                                                           │
└─────────────────────────────────────────────────────────────────────────────────────────┘
```

### 13.1 Gateway Service

| Dimension | Specification |
|---|---|
| **Responsibilities** | API routing, rate limiting (per-tenant), request/response transformation, TLS termination, request logging, CORS, API versioning (`/api/v1/`, `/api/v2/`). |
| **Owned Data** | None. Stateless. Rate limit counters stored in Redis. |
| **REST APIs** | Proxies all downstream service APIs. Exposes health check: `GET /health`. |
| **Published Events** | None. |
| **Consumed Events** | None. |
| **Scaling** | Horizontally via HPA (target: 70% CPU). Minimum 3 replicas across AZs. |
| **Failure Handling** | Circuit breaker (Hystrix pattern) per downstream service. 5xx → retry once with 500ms timeout. If backend is unhealthy for > 30s, circuit opens and returns 503. |

### 13.2 Authentication Service

| Dimension | Specification |
|---|---|
| **Responsibilities** | JWT issuance and validation, OAuth2 authorization code flow, RBAC enforcement, API key management, session management, token refresh. |
| **Owned Data** | `users`, `roles`, `scopes`, `api_keys`, `sessions` tables in PostgreSQL. Token cache in Redis. |
| **REST APIs** | `POST /auth/token` (issue JWT), `POST /auth/refresh` (refresh token), `POST /auth/introspect` (validate token), `GET /auth/userinfo`, `POST /auth/api-keys` (manage API keys). |
| **Published Events** | `UserAuthenticated`, `TokenRevoked`, `APIKeyCreated`. |
| **Consumed Events** | None. |
| **Scaling** | Horizontally. Redis cluster for token cache. Minimum 2 replicas. |
| **Failure Handling** | If Redis is unavailable, fallback to JWT signature verification only (no revocation check). Alert SRE. |

### 13.3 Connector Service

| Dimension | Specification |
|---|---|
| **Responsibilities** | External data source integration, authentication with source systems, incremental sync, state checkpointing, rate limiting outbound calls. |
| **Owned Data** | `connector_configs`, `sync_state`, `sync_history` tables in PostgreSQL. Checkpoint offsets in Redis. |
| **REST APIs** | `POST /connectors/{id}/sync` (trigger sync), `GET /connectors/{id}/status`, `GET /connectors` (list all), `PUT /connectors/{id}` (update config). |
| **Published Events** | `RawDataFetched`, `ConnectorSyncCompleted`, `ConnectorSyncFailed`. |
| **Consumed Events** | `ScheduledSyncTriggered` (from Scheduler). |
| **Scaling** | One instance per connector type. Worker pool within each instance (configurable concurrency). |
| **Failure Handling** | Exponential backoff (1s, 2s, 4s, 8s, max 60s). After 5 failures → DLQ + `ConnectorSyncFailed` alert. Checkpoint ensures restart resumes from last successful offset. |

### 13.4 Knowledge Platform Service

| Dimension | Specification |
|---|---|
| **Responsibilities** | Orchestrates the financial processing pipeline. Manages pipeline stage routing, monitors pipeline health, provides pipeline status APIs. |
| **Owned Data** | `pipeline_jobs`, `pipeline_stages`, `processing_metrics` tables. |
| **REST APIs** | `GET /pipeline/jobs/{id}` (job status), `GET /pipeline/health` (pipeline health), `POST /pipeline/replay/{job_id}` (re-process failed job). |
| **Published Events** | `PipelineStageCompleted`, `PipelineJobCompleted`, `PipelineJobFailed`. |
| **Consumed Events** | All pipeline stage events (`DataValidated`, `PIIDetected`, `DataCleaned`, etc.). |
| **Scaling** | Horizontally. Each pipeline stage is an independent Kafka consumer group. |
| **Failure Handling** | Per-stage DLQs. Pipeline orchestrator tracks stage failures and can re-route or replay. |

### 13.5 Embedding Service

| Dimension | Specification |
|---|---|
| **Responsibilities** | Text-to-vector conversion using OpenAI API or local models. Batching, caching, rate limit management, model fallback. |
| **Owned Data** | Embedding cache in Redis (key: SHA-256 of text, value: vector bytes). |
| **REST APIs** | `POST /embed` (embed text chunks), `GET /embed/models` (list available models). |
| **Published Events** | `EmbeddingGenerated`. |
| **Consumed Events** | `DataCleaned` (from pipeline). |
| **Scaling** | Async workers with semaphore-controlled concurrency (max 50 concurrent OpenAI requests). For local models: GPU node pool with auto-scaling. |
| **Failure Handling** | OpenAI 429 → fallback to `text-embedding-3-small`. Total API failure → re-queue with exponential backoff (max 5 retries). Model version mismatch → alert and halt. |

### 13.6 Retrieval Service

| Dimension | Specification |
|---|---|
| **Responsibilities** | Unified search API (semantic, keyword, hybrid). Metadata filtering, reranking, context building. |
| **Owned Data** | Query logs, search analytics in PostgreSQL. Semantic cache in Redis. |
| **REST APIs** | `POST /retrieve` (hybrid search), `POST /retrieve/semantic` (vector only), `POST /retrieve/keyword` (BM25 only), `GET /retrieve/collections` (list collections). |
| **Published Events** | `RetrievalCompleted` (for analytics). |
| **Consumed Events** | `KnowledgeIndexed` (to invalidate caches). |
| **Scaling** | Read-heavy workload. PostgreSQL read replicas + PgBouncer connection pooling. HPA target: P95 latency < 200ms. |
| **Failure Handling** | If reranker (Cohere) is unavailable, fall back to RRF scores only (graceful degradation). If PostgreSQL read replica is unavailable, route to primary. |

### 13.7 Metadata Service

| Dimension | Specification |
|---|---|
| **Responsibilities** | Manages metadata taxonomy, controlled vocabularies, and metadata enrichment rules. Provides APIs for metadata lookup and validation. |
| **Owned Data** | `taxonomy`, `controlled_vocabularies`, `metadata_rules` tables. |
| **REST APIs** | `GET /metadata/taxonomy`, `GET /metadata/vocabularies/{domain}`, `POST /metadata/validate`. |
| **Published Events** | `TaxonomyUpdated`. |
| **Consumed Events** | None. |
| **Scaling** | Low traffic. 2 replicas sufficient. Heavily cached in Redis (TTL: 1 hour). |
| **Failure Handling** | If unavailable, pipeline stages use cached taxonomy. Stale taxonomy is acceptable for short periods. |

### 13.8 Evaluation Service

| Dimension | Specification |
|---|---|
| **Responsibilities** | Runs automated RAG evaluation (Ragas), tracks retrieval quality metrics, manages golden datasets, generates evaluation reports. |
| **Owned Data** | `evaluation_runs`, `golden_datasets`, `evaluation_metrics` tables. |
| **REST APIs** | `POST /evaluate/run` (trigger evaluation), `GET /evaluate/results/{run_id}`, `POST /evaluate/golden-dataset` (upload golden dataset). |
| **Published Events** | `EvaluationCompleted`. |
| **Consumed Events** | `KnowledgeIndexed` (triggers evaluation on new data). |
| **Scaling** | Batch workload. Runs as Kubernetes CronJob (daily) or on-demand. |
| **Failure Handling** | Evaluation failures do not block the pipeline. Alert AI team if metrics drop below thresholds. |

### 13.9 Agent Service

| Dimension | Specification |
|---|---|
| **Responsibilities** | Hosts LangGraph workflows for all AI applications. Manages agent state, conversation memory, tool execution, and streaming. |
| **Owned Data** | `conversations`, `agent_states`, `workflow_checkpoints` in PostgreSQL. Short-term memory in Redis. |
| **REST APIs** | `POST /agents/{app}/invoke` (invoke agent), `GET /agents/{app}/stream` (SSE stream), `GET /agents/{app}/conversations/{id}`, `POST /agents/{app}/conversations/{id}/feedback`. |
| **Published Events** | `WorkflowCompleted`, `WorkflowFailed`, `HumanApprovalRequested`. |
| **Consumed Events** | `HumanApprovalReceived`. |
| **Scaling** | Stateless workers (state stored externally). HPA based on concurrent conversations. Each replica handles up to 20 concurrent workflows. |
| **Failure Handling** | LangGraph checkpointing enables resume from last completed node on worker restart. LLM timeout (30s) → retry once → fail gracefully with partial report. |

### 13.10 Report Service

| Dimension | Specification |
|---|---|
| **Responsibilities** | Generates formatted reports (PDF, Markdown, HTML) from agent outputs. Manages report templates, versioning, and distribution. |
| **Owned Data** | `reports`, `report_templates` in PostgreSQL. Generated PDFs in MinIO. |
| **REST APIs** | `POST /reports/generate` (generate from template), `GET /reports/{id}`, `GET /reports/{id}/download`. |
| **Published Events** | `ReportGenerated`. |
| **Consumed Events** | `WorkflowCompleted` (auto-generate report from investigation/assessment results). |
| **Scaling** | CPU-intensive (PDF generation). HPA based on queue depth. |
| **Failure Handling** | PDF generation failure → retry with simpler template. Store Markdown version as fallback. |

### 13.11 Notification Service

| Dimension | Specification |
|---|---|
| **Responsibilities** | Sends alerts and notifications via email, Slack, webhook, and in-app channels. Manages notification preferences and delivery tracking. |
| **Owned Data** | `notification_configs`, `notification_log`, `delivery_status` tables. |
| **REST APIs** | `POST /notifications/send`, `GET /notifications/log`, `PUT /notifications/preferences`. |
| **Published Events** | `NotificationDelivered`, `NotificationFailed`. |
| **Consumed Events** | `HumanApprovalRequested`, `FraudAlertCreated`, `EvaluationCompleted`, `ConnectorSyncFailed`, `PipelineJobFailed`. |
| **Scaling** | Horizontally. Rate-limited per channel (email: 100/min, Slack: 50/min). |
| **Failure Handling** | Retry delivery 3 times with exponential backoff. After failure, log and alert ops channel. |

### 13.12 Monitoring Service

| Dimension | Specification |
|---|---|
| **Responsibilities** | Aggregates health checks from all services, provides unified system health dashboard, manages SLO tracking, and triggers automated incident responses. |
| **Owned Data** | `health_checks`, `slo_definitions`, `incidents` tables. Time-series data in Prometheus. |
| **REST APIs** | `GET /monitoring/health` (system-wide), `GET /monitoring/services/{name}/health`, `GET /monitoring/slos`, `POST /monitoring/incidents`. |
| **Published Events** | `IncidentCreated`, `SLOBreached`. |
| **Consumed Events** | All `*Failed` events across the system. |
| **Scaling** | 2 replicas (active-passive). Low traffic. |
| **Failure Handling** | If the monitoring service itself is down, Prometheus alerting rules serve as fallback (configured independently). |

### 13.13 Worker Service

| Dimension | Specification |
|---|---|
| **Responsibilities** | Executes long-running background tasks: batch embedding, bulk re-indexing, data migration, scheduled cleanup, golden dataset evaluation. |
| **Owned Data** | `worker_jobs`, `job_results` tables. |
| **REST APIs** | `POST /workers/jobs` (submit job), `GET /workers/jobs/{id}` (status), `DELETE /workers/jobs/{id}` (cancel). |
| **Published Events** | `WorkerJobCompleted`, `WorkerJobFailed`. |
| **Consumed Events** | `BulkReindexRequested`, `DataMigrationRequested`. |
| **Scaling** | KEDA-based scaling on Kafka consumer lag and job queue depth. Separate worker pools for CPU-intensive (parsing) and IO-intensive (API calls) tasks. |
| **Failure Handling** | Jobs are idempotent. Failed jobs can be retried. Progress checkpointing for long-running jobs (e.g., bulk re-embedding of 1M chunks). |

---

## 14. Event Driven Architecture

### 14.1 Kafka Cluster Configuration

| Parameter | Value | Rationale |
|---|---|---|
| Brokers | 3 (minimum) | Fault tolerance with `min.insync.replicas=2` |
| Replication Factor | 3 | Survive single broker failure |
| Partitions (default) | 12 per topic | Allows up to 12 parallel consumers per group |
| Retention | 7 days | Sufficient for replay/debugging. Long-term storage in MinIO. |
| Compression | LZ4 | Best throughput/compression ratio for structured JSON events |

### 14.2 Topic Design

| Topic | Partition Key | Producers | Consumers | Payload Schema |
|---|---|---|---|---|
| `finai.document.uploaded` | `document_id` | Connector Service | Ingestion Service | `{ document_id, source_system, content_type, s3_path, metadata }` |
| `finai.transaction.imported` | `customer_id` | Connector Service (CDC) | Ingestion Service | `{ transaction_id, customer_id, amount, currency, merchant_id, timestamp }` |
| `finai.data.validated` | `document_id` | Validation Service | PII Detection, Pipeline | `{ document_id, validation_status, quality_score, errors[] }` |
| `finai.data.cleaned` | `document_id` | Cleaning Service | Embedding Service | `{ document_id, cleaned_text, metadata, entities[], quality_score }` |
| `finai.embedding.generated` | `document_id` | Embedding Service | Indexing Service | `{ document_id, chunk_id, vector, model_version, token_count }` |
| `finai.knowledge.indexed` | `collection` | Indexing Service | Evaluation, Cache Invalidation | `{ chunk_id, collection, index_type, timestamp }` |
| `finai.fraud.alert.created` | `alert_id` | Fraud Detection System | Agent Service, Notification | `{ alert_id, transaction_id, customer_id, risk_score, alert_type }` |
| `finai.investigation.requested` | `investigation_id` | Agent Service | Worker Service, Notification | `{ investigation_id, alert_id, agent_id, status }` |
| `finai.report.generated` | `report_id` | Report Service | Notification Service | `{ report_id, investigation_id, report_type, s3_path }` |
| `finai.evaluation.completed` | `run_id` | Evaluation Service | Monitoring, Notification | `{ run_id, dataset_version, metrics{}, pass_fail, timestamp }` |

### 14.3 Event Flow Diagram

```
                        CONNECTORS
                     ┌──────┴──────┐
                     ▼             ▼
          document.uploaded   transaction.imported
                     │             │
                     ▼             ▼
              ┌──────────────────────┐
              │   INGESTION SERVICE  │
              └──────────┬───────────┘
                         ▼
                   data.validated
                         │
              ┌──────────┼──────────┐
              ▼          ▼          ▼
         PII Detection  Parsing  Cleaning
              │          │          │
              └──────────┼──────────┘
                         ▼
                   data.cleaned
                         │
                         ▼
              ┌──────────────────────┐
              │  EMBEDDING SERVICE   │
              └──────────┬───────────┘
                         ▼
               embedding.generated
                         │
                         ▼
              ┌──────────────────────┐
              │   INDEXING SERVICE   │
              └──────────┬───────────┘
                         ▼
               knowledge.indexed
                    │         │
                    ▼         ▼
              Evaluation   Cache
              Service      Invalidation

          ─────── EXTERNAL ────────

          fraud.alert.created ──> Agent Service ──> investigation.requested
                                       │
                                       ▼
                               report.generated ──> Notification Service
```

### 14.4 Retry Strategy & Dead-Letter Queues

**Retry Policy (per consumer):**
1. First failure: Retry immediately.
2. Second failure: Retry after 1 second.
3. Third failure: Retry after 5 seconds.
4. Fourth failure: Route to DLQ topic (`finai.{original_topic}.dlq`).

**DLQ Topics:**
- Each primary topic has a corresponding DLQ: `finai.document.uploaded.dlq`, `finai.data.validated.dlq`, etc.
- DLQ messages include the original payload + error details + retry count + timestamp.
- DLQ retention: 30 days (longer than primary topics for investigation).
- Admin API endpoint `POST /pipeline/replay/{dlq_topic}` replays all DLQ messages after a fix is deployed.
- Alert threshold: if DLQ depth > 100 messages, page the on-call engineer.

**Idempotency:**
- All consumers use the `document_id` as an idempotency key.
- Before processing, check PostgreSQL for existing `document_id` with status `completed`. If found, skip and commit offset.

---

## 15. Database Design

### 15.1 Technology Purpose

| Technology | Purpose | Data Types |
|---|---|---|
| **PostgreSQL + pgvector** | System of record. Relational data, metadata, vector embeddings, full-text search. | Structured + Semi-structured + Vectors |
| **Redis** | Caching (semantic cache, embedding cache, token cache), rate limiting, short-term agent memory, Bloom filters. | Ephemeral key-value |
| **MinIO (S3)** | Immutable object storage for raw documents, generated reports, model artifacts. | Binary files (PDF, images, JSON) |

### 15.2 PostgreSQL Schema (ER Diagram)

```
┌──────────────────┐       ┌──────────────────┐       ┌──────────────────┐
│   source_systems  │       │    documents      │       │ knowledge_chunks │
├──────────────────┤       ├──────────────────┤       ├──────────────────┤
│ id (PK)          │──┐    │ id (PK, UUID)    │──┐    │ id (PK, UUID)    │
│ name             │  │    │ source_system_id │  │    │ document_id (FK) │
│ connector_type   │  │    │ (FK)             │  │    │ collection       │
│ config (JSONB)   │  └───>│ s3_path          │  │    │ content (TEXT)   │
│ created_at       │       │ content_hash     │  │    │ embedding        │
│ updated_at       │       │ file_type        │  └───>│ (VECTOR 3072)    │
└──────────────────┘       │ raw_size_bytes   │       │ metadata (JSONB) │
                           │ metadata (JSONB) │       │ entities (JSONB) │
                           │ pii_report(JSONB)│       │ chunk_index      │
                           │ quality_score    │       │ prev_chunk_id(FK)│
                           │ status           │       │ next_chunk_id(FK)│
                           │ version          │       │ created_at       │
                           │ created_at       │       │ is_active        │
                           │ updated_at       │       └──────────────────┘
                           └──────────────────┘               │
                                    │                         │
                           ┌────────┴─────────┐      ┌───────┴────────┐
                           │ processing_jobs   │      │ evaluation_    │
                           ├──────────────────┤      │ results        │
                           │ id (PK, UUID)    │      ├────────────────┤
                           │ document_id (FK) │      │ id (PK)        │
                           │ stage            │      │ run_id         │
                           │ status           │      │ chunk_id (FK)  │
                           │ error_message    │      │ metric_name    │
                           │ started_at       │      │ metric_value   │
                           │ completed_at     │      │ created_at     │
                           │ retry_count      │      └────────────────┘
                           └──────────────────┘

┌──────────────────┐       ┌──────────────────┐       ┌──────────────────┐
│      users        │       │      roles        │       │  audit_events    │
├──────────────────┤       ├──────────────────┤       ├──────────────────┤
│ id (PK, UUID)    │──┐    │ id (PK)          │       │ id (PK, UUID)    │
│ email            │  │    │ name             │       │ user_id (FK)     │
│ hashed_password  │  │    │ scopes (JSONB)   │       │ action           │
│ role_id (FK)     │──┘───>│ created_at       │       │ resource_type    │
│ tenant_id        │       └──────────────────┘       │ resource_id      │
│ is_active        │                                  │ ip_address       │
│ created_at       │                                  │ user_agent       │
└──────────────────┘                                  │ metadata (JSONB) │
                                                      │ created_at       │
┌──────────────────┐                                  └──────────────────┘
│  conversations   │
├──────────────────┤       ┌──────────────────┐
│ id (PK, UUID)    │       │  reports          │
│ user_id (FK)     │       ├──────────────────┤
│ application      │       │ id (PK, UUID)    │
│ state (JSONB)    │       │ investigation_id │
│ messages (JSONB) │       │ report_type      │
│ created_at       │       │ content (JSONB)  │
│ updated_at       │       │ s3_path          │
└──────────────────┘       │ status           │
                           │ created_at       │
                           └──────────────────┘
```

### 15.3 Partitioning Strategy

| Table | Partition Scheme | Rationale |
|---|---|---|
| `knowledge_chunks` | LIST by `collection`, then RANGE by `created_at` (quarterly) | Isolates collections for query performance; time-based pruning for high-volume data |
| `documents` | RANGE by `created_at` (monthly) | Enables efficient archival of old documents |
| `audit_events` | RANGE by `created_at` (monthly) | Regulatory requirement for 7-year retention; old partitions moved to cold storage |
| `processing_jobs` | RANGE by `started_at` (weekly) | High-write table; weekly partitions keep index sizes manageable |

### 15.4 Redis Strategy

| Use Case | Key Pattern | TTL | Eviction Policy |
|---|---|---|---|
| Embedding cache | `emb:{sha256_hash}` | 30 days | LRU |
| Semantic query cache | `qcache:{sha256_of_query}` | 1 hour | LRU |
| JWT token cache | `token:{jti}` | Token expiry (1 hour) | Volatile-TTL |
| Rate limit counters | `ratelimit:{tenant}:{endpoint}` | 1 minute (sliding window) | Volatile-TTL |
| Agent memory | `memory:{conversation_id}` | 24 hours | LRU |
| Bloom filter (dedup) | `bloom:ingestion` | N/A (persistent) | NoEviction |
| Connector checkpoints | `checkpoint:{connector_id}` | N/A (persistent) | NoEviction |

### 15.5 MinIO Storage Strategy

| Bucket | Content | Lifecycle |
|---|---|---|
| `raw-documents` | Original uploaded documents (PDF, DOCX, JSON) | Retain 7 years (regulatory). Transition to Glacier after 1 year. |
| `processed-documents` | Cleaned text, metadata JSON | Retain 3 years. |
| `generated-reports` | Investigation reports, credit assessments, compliance reports | Retain 7 years. |
| `model-artifacts` | Embedding model weights (for local models), evaluation datasets | Retain indefinitely. Versioned. |
| `pipeline-snapshots` | Dataset version snapshots | Retain 2 years. |

---

## 16. Retrieval Pipeline

```
[User Query] ──> [Query Rewriter] ──> [Embedding] ──> [Metadata Filter]
                                                             │
                                              ┌──────────────┼──────────────┐
                                              ▼              ▼              ▼
                                       [Vector Search] [Keyword Search] [Entity Search]
                                              │              │              │
                                              └──────────────┼──────────────┘
                                                             ▼
                                                      [Hybrid Fusion]
                                                             │
                                                             ▼
                                                       [Reranker]
                                                             │
                                                             ▼
                                                    [Context Builder]
                                                             │
                                                             ▼
                                                    [AI Application]
```

### Stage-by-Stage Explanation

**Stage 1: Query Rewriter / Intent Guardrail**
The raw user query is processed by GPT-4o-mini to:
1. Rewrite for retrieval optimization (e.g., "What's the AML limit?" → "Anti-Money Laundering cash transaction reporting threshold regulations").
2. Classify intent (informational, transactional, navigational).
3. Reject non-financial or harmful queries (prompt injection detection).
4. Extract structured filters from natural language (e.g., "regulations from last year" → `date_range: { from: "2025-01-01", to: "2025-12-31" }`).

Latency budget: < 200ms. If the rewriter exceeds timeout, the original query is used as fallback.

**Stage 2: Embedding**
The rewritten query is embedded into a 3072-dimensional vector using `text-embedding-3-large`. The embedding is cached in Redis (key: SHA-256 of rewritten query text) for 1 hour. Identical queries within the cache window skip this step entirely.

Latency budget: < 100ms (cache hit: < 5ms).

**Stage 3: Metadata Filter Builder**
Structured filters extracted by the Query Rewriter are converted into PostgreSQL WHERE clauses:
```sql
WHERE collection IN ('regulations', 'policies')
  AND metadata->>'jurisdiction' = 'TH'
  AND created_at >= '2025-01-01'
  AND created_at < '2026-01-01'
```
Filters are applied as pre-filters before vector search (pgvector supports filtered ANN search), reducing the candidate set and improving both speed and relevance.

**Stage 4: Vector Search (Semantic)**
pgvector HNSW index is queried with the embedded query vector using cosine distance. Returns top 100 candidates with their cosine similarity scores.
```sql
SELECT id, content, metadata, 1 - (embedding <=> $query_vector) AS score
FROM knowledge_chunks
WHERE collection IN ('regulations', 'policies')
  AND metadata->>'jurisdiction' = 'TH'
ORDER BY embedding <=> $query_vector
LIMIT 100;
```
Latency budget: < 50ms.

**Stage 5: Keyword Search (BM25)**
PostgreSQL full-text search is executed in parallel with vector search:
```sql
SELECT id, content, metadata, ts_rank_cd(content_tsvector, query) AS score
FROM knowledge_chunks, plainto_tsquery('english', $query_text) query
WHERE content_tsvector @@ query
  AND collection IN ('regulations', 'policies')
ORDER BY ts_rank_cd(content_tsvector, query) DESC
LIMIT 100;
```
This catches exact keyword matches that semantic search may miss (e.g., specific regulation numbers like "BOT Circular 15/2565").

Latency budget: < 30ms.

**Stage 6: Hybrid Fusion (RRF)**
Results from vector and keyword search are merged using Reciprocal Rank Fusion:
```
RRF_score(d) = 1/(k + rank_vector(d)) + 1/(k + rank_keyword(d))
```
where `k = 60`. Documents appearing in both result sets receive a boost. The fused list is sorted by RRF score and truncated to top 20 candidates.

**Stage 7: Reranker**
The top 20 candidates are passed to the Cohere Rerank API (`rerank-english-v3.0`) which applies a cross-encoder model to score each (query, document) pair with deep semantic understanding. Results are re-sorted by reranker score and truncated to top `k` (default: 10).

Latency budget: < 100ms for 20 documents.

**Stage 8: Context Builder**
The top k chunks are assembled into a context window for the AI application:
1. Token counting (tiktoken) ensures total context does not exceed the model's window (128K for GPT-4o).
2. Chunks are ordered by relevance score.
3. Adjacent chunks are optionally expanded (if the application requests `expand_context: true`).
4. Context is formatted with source citations: `[Source: {collection}/{document_id}]`.

**End-to-End Latency Target:** P95 < 300ms.

---

## 17. Security

### 17.1 Authentication & Authorization

**Authentication Flow (OAuth2 Authorization Code + PKCE):**
```
User/App ──> Gateway ──> Auth Service ──> Identity Provider (Keycloak/Auth0)
                                │
                                ▼
                         JWT Issued
                         (RS256 signed)
                                │
                                ▼
                         Gateway validates JWT
                         on every request
```

**JWT Structure:**
```json
{
  "sub": "user-018f5c9a...",
  "iss": "finai-auth",
  "aud": "finai-platform",
  "exp": 1753200000,
  "iat": 1753196400,
  "tenant_id": "tenant-001",
  "roles": ["fraud_analyst"],
  "scopes": ["read:transactions", "read:customers", "read:fraud_cases", "write:investigations"],
  "jti": "jwt-018f5c9a..."
}
```

**Token Lifecycle:**
- Access token TTL: 1 hour.
- Refresh token TTL: 24 hours (sliding window).
- Revocation: Token JTI is added to Redis blacklist. Gateway checks blacklist on every request.

### 17.2 RBAC (Role-Based Access Control)

| Role | Collections Accessible | Actions | Tenant Scope |
|---|---|---|---|
| `platform_admin` | All | All CRUD + Admin | All tenants |
| `data_engineer` | All | Read + Pipeline management | Own tenant |
| `fraud_analyst` | `transactions`, `customers`, `merchants`, `fraud_cases`, `policies`, `regulations` | Read + Create investigations | Own tenant |
| `credit_officer` | `customers`, `credit_reports`, `transactions`, `policies` | Read + Create assessments | Own tenant |
| `compliance_officer` | `policies`, `regulations`, `sop`, `audit_logs` | Read + Create reports | Own tenant |
| `support_agent` | `customers`, `transactions`, `support_tickets`, `sop`, `policies` | Read only | Own tenant, assigned region |
| `api_consumer` | As defined by API key scopes | Read only | Own tenant |

**Enforcement:** The Retrieval API appends tenant and role filters to every query:
```sql
-- Injected by Retrieval Service based on JWT claims
AND tenant_id = $jwt_tenant_id
AND collection = ANY($jwt_allowed_collections)
```

### 17.3 Encryption

| Layer | Standard | Implementation |
|---|---|---|
| In-transit | TLS 1.3 | All inter-service communication via mTLS (Istio). External APIs via TLS. |
| At-rest (database) | AES-256 | PostgreSQL Transparent Data Encryption (TDE). |
| At-rest (object storage) | AES-256-GCM | MinIO server-side encryption with KMS-managed keys. |
| PII vault (column-level) | AES-256-GCM | Application-level encryption via `pgcrypto`. Separate encryption key per tenant. |

### 17.4 Secrets Management

- All secrets (database passwords, API keys, encryption keys) stored in **HashiCorp Vault**.
- Kubernetes pods access Vault via the **Vault Agent Injector** sidecar — secrets are injected as files in a tmpfs volume.
- Secret rotation: Database passwords rotate every 90 days. API keys rotate every 180 days. Vault handles rotation automatically.
- No secrets in environment variables, ConfigMaps, or container images.

### 17.5 PII Protection

See §5.5 for the PII Detection Service design. Additionally:
- PII-masked data is the **only** data that reaches the embedding model or vector database.
- Original PII is stored encrypted in the PII Vault, accessible only via the PII Service with `pii:read` scope.
- Audit log entry created for every PII access.

### 17.6 Audit Logs

Every significant action is recorded in the `audit_events` table:

| Event Category | Examples |
|---|---|
| Authentication | Login, logout, token refresh, failed login |
| Data Access | Retrieval queries (query text, results count, collections accessed) |
| Data Modification | Document upload, chunk update, metadata edit |
| PII Access | PII vault read, PII unmasking request |
| Administrative | Role change, API key creation, connector config update |
| Investigation | Investigation created, report generated, human approval/rejection |

**Retention:** 7 years (regulatory requirement). Monthly partitions with cold storage archival after 1 year.

### 17.7 Compliance

| Standard | Applicability | Controls |
|---|---|---|
| PCI-DSS | Card transaction data | Encryption, access controls, audit logging, network segmentation |
| PDPA (Thailand) | Customer PII | PII detection, masking, consent tracking, data subject access requests |
| SOX | Financial reporting data | Audit trails, access controls, change management |
| Basel III | Credit risk data | Data lineage, model governance, validation frameworks |

---

## 18. Observability

### 18.1 Observability Stack

```
┌─────────────┐     ┌─────────────┐     ┌──────────────┐
│ Application │────>│ OTel        │────>│ Jaeger /     │  (Distributed Traces)
│ Services    │     │ Collector   │     │ Tempo        │
│             │     │             │────>│ Prometheus   │  (Metrics)
│             │     │             │────>│ Loki         │  (Logs)
└─────────────┘     └─────────────┘     └──────┬───────┘
                                               │
                                        ┌──────▼───────┐
                                        │   Grafana    │  (Dashboards + Alerts)
                                        └──────────────┘

┌─────────────┐
│ LangGraph   │────────────────────────>│  Langfuse    │  (LLM Observability)
│ Agents      │                         │              │
└─────────────┘                         └──────────────┘
```

### 18.2 Metrics

| Metric | Type | Labels | SLO Target |
|---|---|---|---|
| `finai_request_duration_seconds` | Histogram | `service`, `endpoint`, `status` | P95 < 200ms (retrieval), P95 < 15s (agent) |
| `finai_request_total` | Counter | `service`, `endpoint`, `status` | Error rate < 0.1% |
| `finai_pipeline_stage_duration_seconds` | Histogram | `stage`, `status` | P95 < 5s per stage |
| `finai_kafka_consumer_lag` | Gauge | `topic`, `consumer_group` | Lag < 1000 messages |
| `finai_db_connection_pool_active` | Gauge | `service`, `database` | < 80% pool capacity |
| `finai_embedding_cache_hit_ratio` | Gauge | `model` | > 40% |
| `finai_llm_token_usage_total` | Counter | `model`, `application`, `tenant` | Within budget |
| `finai_llm_cost_dollars` | Counter | `model`, `application`, `tenant` | Tracked per tenant |
| `finai_rag_retrieval_quality` | Gauge | `metric_name`, `collection` | NDCG@10 > 0.75 |
| `finai_pii_detected_total` | Counter | `pii_type`, `source_system` | Monitored |

### 18.3 Distributed Tracing

Every incoming request receives a `trace_id` (W3C Trace Context) propagated through all service calls:

```
trace_id: 4bf92f3577b34da6a3ce929d0e0e4736
│
├── span: gateway.handle_request (5ms)
│   ├── span: auth.validate_jwt (2ms)
│   └── span: retrieval.search (180ms)
│       ├── span: retrieval.embed_query (45ms)
│       │   └── span: openai.embed (40ms)
│       ├── span: retrieval.vector_search (25ms)
│       │   └── span: pgvector.hnsw_search (20ms)
│       ├── span: retrieval.keyword_search (15ms)
│       ├── span: retrieval.hybrid_fusion (5ms)
│       └── span: retrieval.rerank (80ms)
│           └── span: cohere.rerank (75ms)
```

**LLM Tracing (Langfuse):**
Langfuse provides specialized tracing for LangGraph workflows:
- Each LangGraph node is a Langfuse "generation" or "span".
- Token usage, model version, prompt template, and completion are logged.
- Cost per trace is calculated automatically.
- Evaluation scores (Ragas) are attached to traces for quality monitoring.

### 18.4 Structured Logging

All services emit JSON-structured logs to stdout (collected by Fluentd → Loki):

```json
{
  "timestamp": "2026-07-22T10:30:00.123Z",
  "level": "INFO",
  "service": "retrieval-service",
  "trace_id": "4bf92f3577b34da6a3ce929d0e0e4736",
  "span_id": "00f067aa0ba902b7",
  "message": "Hybrid search completed",
  "query_hash": "sha256:abc123...",
  "collection": "regulations",
  "vector_results": 100,
  "keyword_results": 47,
  "fused_results": 20,
  "reranked_results": 10,
  "total_time_ms": 180,
  "tenant_id": "tenant-001"
}
```

**Log Levels:**
- `DEBUG`: Detailed diagnostic info (disabled in production by default).
- `INFO`: Normal operations (search completed, pipeline stage completed).
- `WARN`: Degraded performance, fallback activated (reranker timeout, cache miss spike).
- `ERROR`: Operation failed but service continues (DLQ routing, LLM timeout).
- `FATAL`: Service cannot continue (database unreachable, Kafka cluster down).

### 18.5 Latency Budgets

| Operation | P50 | P95 | P99 | SLO |
|---|---|---|---|---|
| Retrieval API (end-to-end) | 120ms | 250ms | 500ms | P95 < 300ms |
| Embedding (OpenAI API) | 40ms | 80ms | 150ms | P95 < 100ms |
| Vector search (pgvector) | 10ms | 30ms | 50ms | P95 < 50ms |
| Keyword search (FTS) | 8ms | 20ms | 40ms | P95 < 30ms |
| Reranker (Cohere) | 60ms | 100ms | 200ms | P95 < 150ms |
| Agent workflow (Fraud) | 8s | 12s | 18s | P95 < 15s |
| Pipeline stage (single) | 200ms | 1s | 3s | P95 < 5s |

### 18.6 Cost Tracking

| Dimension | Tracked | Granularity |
|---|---|---|
| OpenAI API (Embedding) | Token count × price per 1M tokens | Per-tenant, per-model, daily |
| OpenAI API (GPT-4o) | Input/output tokens × price | Per-tenant, per-application, per-request |
| Cohere Rerank | Number of search units | Per-tenant, daily |
| Infrastructure (K8s) | CPU/memory hours per service | Per-service, hourly |
| Storage (PostgreSQL) | Disk usage per collection | Per-collection, daily |
| Storage (MinIO) | Object count + bytes per bucket | Per-bucket, daily |

Monthly cost reports are generated per tenant and per application. Anomaly detection alerts when any cost dimension exceeds 2x the 30-day rolling average.

---

## 19. Deployment

### 19.1 Container Strategy

All services are containerized using multi-stage Docker builds:

```dockerfile
# Example: Retrieval Service
FROM python:3.12-slim AS builder
WORKDIR /app
COPY requirements.txt .
RUN pip install --no-cache-dir -r requirements.txt

FROM python:3.12-slim AS runtime
WORKDIR /app
COPY --from=builder /usr/local/lib/python3.12/site-packages /usr/local/lib/python3.12/site-packages
COPY src/ ./src/
RUN useradd -r -s /bin/false appuser
USER appuser
EXPOSE 8000
CMD ["uvicorn", "src.main:app", "--host", "0.0.0.0", "--port", "8000"]
```

**Image Registry:** Private container registry (ECR / GCR). Images tagged with Git commit SHA + semantic version.

### 19.2 Kubernetes Architecture

```
┌─────────────────────────────────────────────────────┐
│                  Kubernetes Cluster                   │
│                                                       │
│  ┌─────────────────┐  ┌─────────────────────────┐   │
│  │ Namespace:       │  │ Namespace:               │   │
│  │ finai-platform   │  │ finai-apps               │   │
│  │                  │  │                          │   │
│  │ - gateway        │  │ - fraud-agent            │   │
│  │ - auth-service   │  │ - credit-agent           │   │
│  │ - connector-svc  │  │ - compliance-agent       │   │
│  │ - pipeline-*     │  │ - support-copilot        │   │
│  │ - embedding-svc  │  │                          │   │
│  │ - retrieval-svc  │  └─────────────────────────┘   │
│  │ - metadata-svc   │                                │
│  │ - evaluation-svc │  ┌─────────────────────────┐   │
│  │ - report-svc     │  │ Namespace:               │   │
│  │ - notification   │  │ finai-data               │   │
│  │ - monitoring-svc │  │                          │   │
│  │ - worker-svc     │  │ - postgresql (StatefulSet)│  │
│  └─────────────────┘  │ - redis (StatefulSet)    │   │
│                        │ - kafka (StatefulSet)    │   │
│  ┌─────────────────┐  │ - minio (StatefulSet)    │   │
│  │ Namespace:       │  └─────────────────────────┘   │
│  │ finai-observ     │                                │
│  │                  │  ┌─────────────────────────┐   │
│  │ - prometheus     │  │ Namespace:               │   │
│  │ - grafana        │  │ istio-system             │   │
│  │ - loki           │  │                          │   │
│  │ - langfuse       │  │ - istiod                 │   │
│  │ - otel-collector │  │ - istio-ingress          │   │
│  └─────────────────┘  └─────────────────────────┘   │
└─────────────────────────────────────────────────────┘
```

**Resource Quotas per Namespace:**

| Namespace | CPU Limit | Memory Limit | Pod Limit |
|---|---|---|---|
| `finai-platform` | 32 cores | 64 GB | 100 |
| `finai-apps` | 16 cores | 32 GB | 50 |
| `finai-data` | 24 cores | 96 GB | 20 |
| `finai-observ` | 8 cores | 32 GB | 30 |

### 19.3 Helm Chart Structure

```
finai-platform/
├── charts/
│   ├── gateway/
│   │   ├── Chart.yaml
│   │   ├── values.yaml
│   │   └── templates/
│   │       ├── deployment.yaml
│   │       ├── service.yaml
│   │       ├── hpa.yaml
│   │       ├── pdb.yaml              # Pod Disruption Budget
│   │       └── networkpolicy.yaml
│   ├── retrieval-service/
│   ├── embedding-service/
│   ├── ... (one sub-chart per service)
│   └── common/                        # Shared templates
├── values/
│   ├── values-dev.yaml
│   ├── values-staging.yaml
│   └── values-production.yaml
└── Chart.yaml
```

### 19.4 CI/CD Pipeline (GitHub Actions)

```
┌──────────┐    ┌──────────┐    ┌──────────┐    ┌──────────┐    ┌──────────┐
│  Commit  │───>│  Lint +  │───>│  Unit    │───>│  Build   │───>│  Push    │
│  Push    │    │  Type    │    │  Tests   │    │  Docker  │    │  to ECR  │
│          │    │  Check   │    │          │    │  Image   │    │          │
└──────────┘    └──────────┘    └──────────┘    └──────────┘    └──────────┘
                                                                      │
┌──────────┐    ┌──────────┐    ┌──────────┐    ┌──────────┐         │
│Production│<───│ Staging  │<───│ Int.     │<───│ Deploy   │<────────┘
│ (Manual  │    │ (Auto    │    │ Tests    │    │ to Dev   │
│  Approve)│    │  Promote)│    │          │    │ (Auto)   │
└──────────┘    └──────────┘    └──────────┘    └──────────┘
```

**Environment Promotion:**
- **Dev:** Auto-deploy on every push to `main`.
- **Staging:** Auto-promote after integration tests pass in Dev.
- **Production:** Manual approval gate. Requires sign-off from engineering lead.

### 19.5 Deployment Strategies

| Service Type | Strategy | Rationale |
|---|---|---|
| Stateless services (Gateway, Retrieval, Agent) | Rolling Update | Zero-downtime with `maxSurge: 25%`, `maxUnavailable: 0` |
| Embedding model upgrade | Blue/Green | A/B test retrieval quality before cutover. Run both model versions in parallel, compare NDCG@10. |
| Database migrations | Expand-and-contract | Add new columns/tables first (expand), deploy code that uses them, then remove old columns (contract). Never break backward compatibility. |
| Kafka topic schema changes | Dual-write | Write to both old and new topics during migration. Consumers migrate independently. |

### 19.6 HPA Configuration

```yaml
# Example: Retrieval Service HPA
apiVersion: autoscaling/v2
kind: HorizontalPodAutoscaler
metadata:
  name: retrieval-service-hpa
spec:
  scaleTargetRef:
    apiVersion: apps/v1
    kind: Deployment
    name: retrieval-service
  minReplicas: 3
  maxReplicas: 20
  metrics:
    - type: Resource
      resource:
        name: cpu
        target:
          type: Utilization
          averageUtilization: 70
    - type: Pods
      pods:
        metric:
          name: http_request_duration_seconds_p95
        target:
          type: AverageValue
          averageValue: "200m"    # 200ms P95 latency target
  behavior:
    scaleUp:
      stabilizationWindowSeconds: 60
      policies:
        - type: Percent
          value: 50
          periodSeconds: 60
    scaleDown:
      stabilizationWindowSeconds: 300
      policies:
        - type: Percent
          value: 10
          periodSeconds: 120
```

---

## 20. Scalability

### 20.1 Scaling Ingestion

| Dimension | Strategy |
|---|---|
| **Connector throughput** | Horizontal: deploy multiple connector instances per source. Vertical: increase worker pool concurrency. |
| **Kafka throughput** | Increase partition count per topic. Target: 12 partitions = 12 parallel consumers per group. |
| **Pipeline throughput** | KEDA scales pipeline workers based on Kafka consumer lag. Target: process 10K documents/hour. |
| **Batch ingestion spikes** | Pre-scale workers before scheduled batch jobs (e.g., daily OFAC update). |

### 20.2 Scaling Embeddings

| Dimension | Strategy |
|---|---|
| **OpenAI API limits** | Tier 5: 10K RPM, 10M TPM. Use async batching (100 chunks/request). |
| **Rate limit headroom** | Monitor usage at 70% threshold. If nearing limit, activate fallback model (`text-embedding-3-small`). |
| **Local model option** | For PII-sensitive data or cost optimization: deploy ONNX-optimized embedding model on GPU nodes (A10G). |
| **Cold start** | Pre-warm embedding cache with high-frequency document types during off-peak hours. |

### 20.3 Scaling Retrieval

| Dimension | Strategy |
|---|---|
| **Query throughput** | PostgreSQL read replicas (up to 5). PgBouncer connection pooling (max 200 connections per replica). |
| **Index performance** | HNSW `ef_search` parameter tuned per collection: high-value collections (regulations) use `ef_search=200` for higher recall; high-volume collections (transactions) use `ef_search=50` for speed. |
| **Semantic caching** | Redis semantic cache for frequent queries. Hit rate target: > 30%. |
| **Result caching** | Full result caching for identical queries (same hash) within 1-hour window. |

### 20.4 Scaling Kafka

| Dimension | Strategy |
|---|---|
| **Partition rebalancing** | Use Confluent Auto Data Balancer or Cruise Control for partition distribution. |
| **Consumer group scaling** | KEDA scales consumer pods based on `kafka_consumergroup_lag`. Scale-up threshold: lag > 500 messages. |
| **Broker scaling** | Vertical: increase broker memory/CPU. Horizontal: add brokers (requires partition reassignment). |
| **Topic retention** | High-volume topics (`transaction.imported`): 3-day retention + compact. Low-volume topics: 7-day retention. |

### 20.5 Scaling PostgreSQL

| Dimension | Strategy |
|---|---|
| **Write throughput** | Batch inserts (1000 rows per transaction). Use `COPY` for bulk loading. |
| **Read throughput** | Read replicas (async replication, < 100ms lag). Route all retrieval queries to replicas. |
| **Connection management** | PgBouncer in transaction pooling mode. Max 200 client connections → 20 server connections per database. |
| **Vacuum** | Autovacuum tuned: `autovacuum_vacuum_scale_factor = 0.05`, `autovacuum_analyze_scale_factor = 0.02`. |
| **Index maintenance** | REINDEX CONCURRENTLY scheduled weekly for HNSW indexes during off-peak hours. |
| **Storage** | Partitioned tables. Old partitions (> 2 years) archived to MinIO and detached. |

### 20.6 Scaling Redis

| Dimension | Strategy |
|---|---|
| **Memory** | Monitor usage. Alert at 80% capacity. Eviction policy: `allkeys-lru` for cache instances, `noeviction` for persistent data. |
| **Throughput** | Redis Cluster (6 nodes: 3 masters + 3 replicas) for horizontal scaling. Shard by key prefix. |
| **Availability** | Redis Sentinel for automatic failover. Multi-AZ deployment. |
| **Large keys** | Bloom filter (`bloom:ingestion`) size monitored. Rotate and recreate if false positive rate exceeds 1%. |

### 20.7 Caching Architecture

```
┌─────────────────────────────────────────────────────────────────┐
│                     CACHING LAYERS                               │
│                                                                   │
│  L1: In-process (LRU, 100MB per pod)                             │
│      - Taxonomy lookups, controlled vocabularies                  │
│      - TTL: 5 minutes                                            │
│                                                                   │
│  L2: Redis (shared across pods)                                   │
│      - Embedding cache (30-day TTL)                               │
│      - Semantic query cache (1-hour TTL)                          │
│      - JWT validation cache (token-expiry TTL)                    │
│      - Agent memory (24-hour TTL)                                 │
│                                                                   │
│  L3: PostgreSQL materialized views                                │
│      - Pre-computed aggregations for dashboards                   │
│      - Refreshed hourly                                           │
│                                                                   │
│  L4: CDN (CloudFront / CloudFlare)                               │
│      - Static assets, API documentation                           │
│      - TTL: 24 hours                                              │
└─────────────────────────────────────────────────────────────────┘
```

### 20.8 Background Workers

Worker Service uses a priority-based job queue:

| Priority | Job Type | Max Concurrency | Timeout |
|---|---|---|---|
| Critical | Re-indexing after embedding model upgrade | 10 workers | 4 hours |
| High | Batch embedding for new documents | 20 workers | 1 hour |
| Medium | Evaluation runs | 5 workers | 30 minutes |
| Low | Cleanup, archival, report generation | 3 workers | 15 minutes |

Workers are implemented using Python `asyncio` task pools with Redis-backed job queues (using Redis Streams). KEDA scales worker pods based on queue depth.

---

## 21. Technology Stack

| Category | Technology | Version | Purpose |
|---|---|---|---|
| **Language** | Python | 3.12+ | All services (backend, pipeline, agents) |
| **API Framework** | FastAPI | 0.110+ | REST APIs with async support |
| **Agent Framework** | LangGraph | 0.2+ | Stateful agent workflows with checkpointing |
| **LLM Client** | OpenAI SDK | 1.30+ | GPT-4o, text-embedding-3-large |
| **Relational DB** | PostgreSQL | 16+ | System of record, metadata, audit |
| **Vector DB** | pgvector | 0.7+ | HNSW vector index integrated with PostgreSQL |
| **Cache** | Redis | 7.2+ | Caching, rate limiting, short-term state |
| **Message Broker** | Apache Kafka | 3.7+ | Event-driven pipeline orchestration |
| **Object Storage** | MinIO | Latest | S3-compatible document storage |
| **Tracing** | OpenTelemetry | 1.25+ | Distributed tracing + metrics export |
| **Metrics** | Prometheus | 2.50+ | Metrics collection and alerting |
| **Dashboards** | Grafana | 11+ | Visualization and alerting |
| **LLM Observability** | Langfuse | 2.0+ | LLM trace logging, cost tracking |
| **Container** | Docker | 25+ | Service containerization |
| **Orchestration** | Kubernetes | 1.29+ | Container orchestration |
| **Package Manager** | Helm | 3.14+ | Kubernetes deployment packaging |
| **CI/CD** | GitHub Actions | N/A | Build, test, deploy pipelines |
| **Service Mesh** | Istio | 1.22+ | mTLS, traffic management, network policies |
| **Autoscaling** | KEDA | 2.14+ | Event-driven pod autoscaling |
| **Secrets** | HashiCorp Vault | 1.16+ | Secrets management and rotation |
| **PII Detection** | Microsoft Presidio | 2.2+ | PII identification and masking |
| **Reranking** | Cohere Rerank | v3 | Neural reranking for retrieval |
| **NER** | spaCy | 3.7+ | Financial entity extraction |

---

## 22. Design Decisions & Technology Tradeoffs

### Decision 1: pgvector vs. Dedicated Vector DB (Pinecone, Weaviate, Qdrant)

| Factor | pgvector | Dedicated Vector DB |
|---|---|---|
| **Operational complexity** | ✅ Single PostgreSQL cluster | ❌ Additional system to manage |
| **Metadata filtering** | ✅ Native SQL JOIN + WHERE | ⚠️ Limited filtering capabilities |
| **Transactional consistency** | ✅ ACID with relational data | ❌ Eventual consistency |
| **Scale (>100M vectors)** | ⚠️ Requires partitioning + replicas | ✅ Purpose-built for scale |
| **Performance** | ⚠️ ~20ms for 1M vectors (HNSW) | ✅ ~5ms for 1M vectors |

**Decision:** Use pgvector. At our scale (~10M vectors initially, ~100M at peak), pgvector with HNSW provides sufficient performance. The operational simplicity of a single PostgreSQL cluster and the ability to perform filtered vector search with SQL JOINs outweigh the raw performance advantage of dedicated vector DBs. **Migration path:** If we exceed 500M vectors or P95 vector search exceeds 100ms, evaluate Qdrant as a read-through cache in front of PostgreSQL.

### Decision 2: OpenAI API vs. Self-hosted Embedding Models

| Factor | OpenAI API | Self-hosted |
|---|---|---|
| **Quality** | ✅ State-of-the-art | ⚠️ Slightly lower quality |
| **Latency** | ⚠️ Network latency (~50ms) | ✅ Local inference (~20ms) |
| **Cost at scale** | ⚠️ $0.13/1M tokens | ✅ Fixed infrastructure cost |
| **PII concerns** | ⚠️ Data leaves network | ✅ Data stays on-premise |
| **Operational burden** | ✅ Zero ops | ❌ GPU infrastructure + model management |

**Decision:** Start with OpenAI API. PII is masked before embedding, addressing the data sovereignty concern. At current volume (~50M tokens/day = ~$6.50/day), API cost is negligible. **Migration path:** When volume exceeds 500M tokens/day ($65/day), deploy a self-hosted model (e.g., `bge-large-en-v1.5` on ONNX Runtime) for batch embeddings while keeping OpenAI for query embeddings (where quality matters most).

### Decision 3: Kafka vs. Redis Streams vs. RabbitMQ

| Factor | Kafka | Redis Streams | RabbitMQ |
|---|---|---|---|
| **Durability** | ✅ Disk-based, replicated | ⚠️ Memory-based (with AOF) | ✅ Disk-based |
| **Throughput** | ✅ 100K+ msg/sec per partition | ⚠️ Lower throughput | ⚠️ Moderate |
| **Replay** | ✅ Consumer offset reset | ⚠️ Limited | ❌ No replay |
| **Ordering** | ✅ Per-partition ordering | ✅ Per-stream ordering | ❌ No ordering guarantee |
| **Ecosystem** | ✅ KEDA, Kafka Connect, CDC | ⚠️ Limited | ⚠️ Moderate |
| **Complexity** | ❌ ZooKeeper/KRaft, broker management | ✅ Already have Redis | ✅ Simple |

**Decision:** Use Kafka. The pipeline processes 50M+ transactions/day, requiring high-throughput durable message streaming. Kafka's replay capability is critical for re-processing failed batches. The KEDA integration enables autoscaling pipeline workers based on consumer lag.

### Decision 4: LangGraph vs. LangChain Agents vs. Custom Agent Framework

| Factor | LangGraph | LangChain AgentExecutor | Custom |
|---|---|---|---|
| **State management** | ✅ First-class state machine | ⚠️ Implicit state | ❌ Build from scratch |
| **Checkpointing** | ✅ Built-in persistence | ❌ Manual | ❌ Manual |
| **Human-in-the-loop** | ✅ Native interrupt/resume | ⚠️ Awkward | ❌ Manual |
| **Debugging** | ✅ Graph visualization | ⚠️ Opaque chain | ✅ Full control |
| **Streaming** | ✅ Node-level streaming | ✅ Token-level streaming | ❌ Manual |
| **Complexity** | ⚠️ Learning curve for graph concepts | ✅ Simple | ❌ High development effort |

**Decision:** Use LangGraph. The fraud investigation workflow requires multi-step reasoning with conditional branching (re-fetch on low confidence), human approval gates, and crash recovery (checkpoint/resume). LangGraph's stateful graph model maps directly to these requirements.

### Decision 5: Monorepo vs. Multi-repo

**Decision:** Monorepo. All services live in a single Git repository with a shared `libs/` directory for common code (models, schemas, utilities). This enables:
- Atomic cross-service changes (e.g., updating the `RawDataEvent` schema in one PR).
- Shared CI/CD pipeline with per-service build triggers.
- Consistent dependency management via a single `pyproject.toml` (using workspace features).

---

## 23. Failure Scenarios

### Scenario 1: OpenAI API Outage

| Impact | Affected Services | Mitigation |
|---|---|---|
| No new embeddings | Embedding Service | Kafka messages queue up. Pipeline stalls but does not lose data. Resume when API recovers. |
| No agent responses | Agent Service | Return 503 to caller. UI shows "AI temporarily unavailable" with estimated recovery time. |
| No query rewriting | Retrieval Service | Fall back to raw user query (skip rewriting step). Retrieval still works with reduced quality. |

**Recovery:** Automated. Exponential backoff retries. Kafka consumer lag triggers PagerDuty alert if lag exceeds 10K messages.

### Scenario 2: PostgreSQL Primary Down

| Impact | Affected Services | Mitigation |
|---|---|---|
| No writes | All write-path services | Kafka buffers incoming data. No data loss. |
| Reads degrade | Retrieval Service | Route all reads to replicas (async replication, < 100ms lag). |
| Auth fails | Auth Service | JWT validation continues (stateless signature check). New token issuance fails → return cached tokens if available. |

**Recovery:** Automated failover via Patroni (< 30 seconds). Replicas promote to primary.

### Scenario 3: Kafka Cluster Down

| Impact | Affected Services | Mitigation |
|---|---|---|
| Pipeline halts | All pipeline services | Connectors buffer locally (in-memory queue, max 10K events). |
| Events lost? | All producers | Producers use `acks=all` + `enable.idempotence=true`. No events lost if at least 2 brokers survive. |
| Alerts delayed | Fraud system | Direct REST fallback: fraud alerts bypass Kafka and call Agent Service synchronously. |

**Recovery:** Kafka broker restart. If KRaft controller is lost, manual intervention required (~15 minutes).

### Scenario 4: Redis Cluster Down

| Impact | Affected Services | Mitigation |
|---|---|---|
| Cache miss spike | All services | Services fall back to direct database queries. Latency increases 2–3x. |
| Rate limiting fails | Gateway | Gateway switches to local in-memory rate limiting (approximate, per-pod). |
| Agent memory lost | Agent Service | Short-term memory unavailable. Agents operate without conversation context. Long-term memory in PostgreSQL unaffected. |

**Recovery:** Redis Sentinel triggers automatic failover. If cluster is completely down, restart from RDB snapshot (< 5 minutes data loss for cache is acceptable).

### Scenario 5: Embedding Model Version Mismatch

| Impact | Affected Services | Mitigation |
|---|---|---|
| Retrieval quality degrades | Retrieval Service | Old embeddings (model v1) are incompatible with new query embeddings (model v2). Cosine similarity scores become meaningless. |

**Recovery:**
1. Blue/Green deployment: deploy new model version alongside old.
2. Re-embed all chunks with new model (background worker job, ~48 hours for 10M chunks).
3. A/B test retrieval quality with golden dataset.
4. Cut over only when new model's NDCG@10 ≥ old model's score.
5. Archive old embeddings for rollback.

### Scenario 6: PII Leak (Detection Failure)

| Impact | Severity | Response |
|---|---|---|
| PII reaches vector DB or LLM | **Critical** | Immediate incident. Trigger data breach protocol. |

**Prevention:** Defense in depth:
1. PII Detection Service scans all text (primary defense).
2. Embedding Service runs a secondary lightweight PII regex check before API call.
3. Quarterly audit: sample 1000 random chunks and manually verify no PII present.
4. Langfuse logs do NOT store full prompt text in production — only metadata.

---

## 24. Future Evolution

### Phase 1 (Current — Months 1–6)
- Deploy core Knowledge Platform with 3 data categories.
- Launch Fraud Investigation Assistant as first AI application.
- Establish evaluation framework and baseline metrics.

### Phase 2 (Months 7–12)
- Launch Credit Risk, Compliance, and Customer Support applications.
- Implement multi-tenant isolation for SaaS deployment.
- Deploy self-hosted embedding model for PII-sensitive data.
- Add knowledge graph layer (Neo4j) for entity relationship queries.

### Phase 3 (Months 13–18)
- **Fine-tuned models**: Train domain-specific LLMs on financial data for improved accuracy.
- **Real-time streaming retrieval**: Replace batch pipeline with streaming (Flink) for sub-second knowledge freshness.
- **Multi-modal support**: Ingest and embed images (scanned checks, signatures) and audio (call center recordings).
- **Federated deployment**: Support on-premise + cloud hybrid for regulated institutions.

### Phase 4 (Months 19–24)
- **Agentic platform**: Enable business users to create custom AI workflows (low-code agent builder on top of LangGraph).
- **Cross-tenant knowledge sharing**: Anonymized, aggregated knowledge (e.g., fraud patterns) shared across tenants with differential privacy.
- **Active learning**: Human feedback on agent outputs feeds back into retrieval quality improvement (RLHF for retrieval).

---

*End of Architecture Specification.*
