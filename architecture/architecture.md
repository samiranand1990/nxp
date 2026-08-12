# High-Level Solution Architecture — Data-to-LLM / RAG Chatbot

This is a design-only exercise (Part D of the assignment). No chatbot is implemented.

## Application View

```text
                        User (analyst / manager / engineer)
                                    |
                                    v
                               Chat API
                                    |
                                    v
                             Query Router
                            /              \
                           v                v
                  Gold Query Engine    Vector DB (docs)
                  (SQL over Delta/      (FAQs, Electricity
                   Parquet Gold          Maps docs, domain
                   tables)               knowledge)
                           \                /
                            v              v
                              Context Builder
                                    |
                                    v
                                   LLM
                                    |
                                    v
                             Grounded Answer
```

Query routing decision:
- **Structured questions** ("What was FR's nuclear share yesterday?") → query Gold tables directly (SQL/DataFrame query), not vector search. Numbers must come from the data, not be invented or approximated by an LLM.
- **Documentation questions** ("What does 'fossil-free percentage' mean?") → vector search over embedded FAQ/doc chunks.
- **Mixed questions** → both retrieval paths run, and the LLM composes the final answer from both contexts.

This avoids the common RAG mistake of dumping structured, frequently-changing tabular data into a vector store — vector similarity is a poor substitute for exact aggregation/filtering, and embeddings would go stale on every pipeline run.

## Infrastructure View

```text
Electricity Maps API
        |
        v
   ETL Pipeline (this repo)
   Bronze -> Silver -> Gold
   (Delta Lake on object storage / local disk)
        |
        v
  Gold Delta/Parquet tables  <---- read by ---->  Gold Query Engine
        |                                          (e.g. DuckDB / Spark SQL
        |                                           against Delta tables)
        v
  Doc corpus (FAQs, ElectricityMaps
  docs, domain notes)
        |
        v
  Embedding pipeline --> Vector DB (e.g. pgvector / Chroma / Pinecone)
                                    |
                                    v
                            Retrieval API
                                    |
             Query Router  <---------------------->  Retrieval API
             + Chat API (FastAPI)
                    |
                    v
             LLM provider (API call)
                    |
                    v
             Chat UI (thin client)
```

Component notes:
- **Gold Query Engine**: a lightweight SQL layer (e.g. DuckDB reading Delta/Parquet directly, or Spark SQL) exposed via an internal query tool the LLM can call (function calling / tool use), rather than free-text SQL generation without guardrails.
- **Vector DB**: holds chunked, embedded unstructured docs only — not structured Gold rows.
- **Chat API**: orchestrates the query router, calls both retrieval paths as needed, assembles context, calls the LLM, and returns a grounded answer with source attribution (which Gold row / which doc chunk).
- **Freshness**: the vector index and Gold tables are refreshed on each pipeline run; the chatbot always reads current Gold data, so answers reflect the latest ingested day rather than a stale snapshot baked into the LLM.

## Key Design Decisions

1. **Don't vectorize Gold data.** Structured facts are queried directly; only unstructured docs go through embeddings/vector search.
2. **Tool-use over raw SQL generation.** The LLM calls a constrained "query Gold" tool (parameterized, not arbitrary SQL) to avoid injection/hallucinated queries.
3. **Answers must cite their source** (Gold table + row, or doc chunk) so users can verify a number against the underlying data.
4. **No LLM training or fine-tuning** — retrieval grounding is sufficient for this use case, and it keeps the model swappable.
