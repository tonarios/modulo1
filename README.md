# Pipeline Medallón · Hacker News

Pipeline de datos de tres capas (**Bronze / Silver / Gold**) sobre la [API pública de Hacker News](https://github.com/HackerNews/API). Ingiere las historias y vacantes destacadas, las valida con contratos tipados, genera *embeddings* de texto y expone una **búsqueda semántica** por similitud coseno — todo **idempotente** y **reproducible** (uv + Docker).

```
infra → bronze → silver → gold → search → tests → package → assemble
```

## Arquitectura

| Capa | Qué hace | Tecnología |
|------|----------|------------|
| **Bronze** | Almacena el JSON crudo tal cual llega de la API. **Append-only**: cada ingesta escribe un `batch_id` nuevo y persiste la *semilla* de IDs. | SQLite (`bronze_raw_payloads`) |
| **Silver** | Valida y tipa cada registro. Lo válido entra por **UPSERT** `ON CONFLICT(id) DO UPDATE`; lo inválido cae a cuarentena. Umbral de calidad: >20% ⇒ falla. | Pydantic v2, SQLite |
| **Gold** | Documento consolidado → embedding (384d) → BLOB `float32` en SQLite (fuente de verdad) + índice FAISS reconstruible. Idempotencia por `text_hash`. | sentence-transformers, FAISS |
| **Search** | `semantic_search(query, top_k=3)`: embebe la query, L2-normaliza y consulta FAISS por coseno. | FAISS `IndexIDMap(IndexFlatIP)` |

**Modelo de embeddings:** `sentence-transformers/all-MiniLM-L6-v2` (384 dimensiones).

## Requisitos

- Python 3.11
- [`uv`](https://docs.astral.sh/uv/) (entorno local) **o** Docker (ejecución en contenedor)

Dependencias con versiones **fijas** (`==`) en `pyproject.toml` / `requirements.txt`: pydantic 2.12.5 · sentence-transformers 3.3.1 · torch 2.5.1 · faiss-cpu 1.13.0 · numpy 2.0.2.

## Uso rápido (Makefile)

### Local con `uv`
```bash
make sync        # provisiona el entorno (py3.11 + deps ==)
make batch       # 1ª ingesta: bronze → silver → gold → FAISS
make reingest    # 2ª ingesta seeded (protocolo de idempotencia)
make search      # búsqueda semántica de demostración
make test        # suite de pruebas (pytest), sin tocar la API
```

### Contenedor con Docker
```bash
make docker-e2e     # build + las dos corridas (§6) end-to-end
make docker-search  # búsqueda semántica en contenedor
```
El estado persistente (`medallion.db` + `faiss.index`) se monta en `./data`; el modelo se cachea en un volumen `hf-cache`.

### CLI directa
```bash
uv run python main.py --batch batch_001
uv run python main.py --reingest-seed batch_001
uv run python main.py --search "startup funding and python developers" --top-k 3
```

## Idempotencia (re-ingesta *seeded*)

La 2ª corrida genera un `batch_id` **nuevo**, relee la **semilla** de IDs de la 1ª y **re-llama la API en vivo**. Criterio de éxito:

- **Silver** `filas_nuevas = 0` — UPSERT por clave natural `id` (medido *net-new*, no con `changes()`).
- **Gold** `vectores_nuevos = 0` — UPSERT por `item_id` comparando `text_hash`; los cambiados se actualizan **in-place**, nunca se duplican.
- **Bronze** siempre crece (append-only, un `batch_id` por ingesta).

> **Nota — dato vivo:** la semilla fija las listas top/ask/job, pero los comentarios raíz se re-descubren en vivo desde los `kids` de cada historia. Si HN gana comentarios entre corridas, Silver puede reportar `filas_nuevas > 0` **por comentarios** — comportamiento esperado, no un bug. Lo garantizado siempre: Gold sin vectores nuevos ni duplicados, historias/vacantes estables, Bronze append-only.

## Pruebas

```bash
make test   # o: uv run pytest -q
```
5 pruebas (PRD §6), todas **independientes de la API** (modelo de embeddings mockeado de forma determinista; FAISS real): validación Silver, idempotencia UPSERT, reconstrucción de embeddings + FAISS, no-regeneración por hash, y umbral de cuarentena.

## Estructura

```
src/
  config.py       # rutas, endpoints, get_connection() (PRAGMA foreign_keys=ON)
  http_client.py  # get_json() con timeout, reintentos y backoff
  bronze.py       # ingesta cruda append-only + semilla + reingest_seed
  silver.py       # modelos Pydantic v2, UPSERT, cuarentena
  gold.py         # document builder, embeddings BLOB, índice FAISS
  search.py       # semantic_search(query, top_k)
tests/            # conftest + fixtures mock + pruebas §6
main.py           # CLI (argparse)
notebook/         # pipeline.ipynb — demo interactiva
docs/PRD.md       # diseño (fuente de verdad)
docs/HEARTBEAT.md # estado del avance por capa
```

## Diseño y documentación

- **`docs/PRD.md`** — especificación completa del diseño (fuente de verdad).
- **`docs/HEARTBEAT.md`** — estado del pipeline por capa y bitácora de decisiones.
- **`CLAUDE.md`** — orquestador del arnés de construcción.
