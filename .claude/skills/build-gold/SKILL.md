---
name: build-gold
description: Construye la capa Gold (src/gold.py) del pipeline Medallón HN — document builder, embeddings all-MiniLM-L6-v2 persistidos como BLOB float32 en gold_embeddings, idempotencia por text_hash e índice FAISS IndexIDMap reconstruible desde SQLite. Úsala tras build-silver. Delega la implementación a un subagente.
---

# Skill: build-gold

## Objetivo
Implementar la **Capa Gold** (vectorización e indexación). Ver `docs/PRD.md §4 (Gold)`.

## Precondición (gate)
- `build-silver` en estado `✅` en `docs/HEARTBEAT.md` (hay stories/jobs/comments tipados).

## Protocolo de ejecución — DELEGAR A SUBAGENTE
Lanza un subagente `general-purpose` con este encargo:

> Implementa la capa Gold del pipeline Medallón HN según `docs/PRD.md §4 Gold`. Lee de `silver_stories`, `silver_jobs`, `silver_comments`.
> Archivo objetivo: `src/gold.py`.
> Requisitos:
> - **Document builder** (§4 #1): `título + (text si existe) + (concatenación de textos de comentarios raíz, SOLO para stories)`. Campos ausentes se omiten sin separadores vacíos. Jobs = `título + text`.
> - Modelo de embeddings `sentence-transformers/all-MiniLM-L6-v2` (384 dims).
> - Tabla `gold_embeddings` con esquema EXACTO §4 #3: `item_id` PK, `entity_type`, `consolidated_text`, `text_hash` (SHA-256), `embedding_vector` BLOB (`float32.tobytes()`), `updated_at`.
> - **Idempotencia por hash (conteo estable)**: UPSERT por `item_id`. Si `text_hash` no cambió → salta re-embebido. Si cambió → regenera y **actualiza in-place** (cuenta como `vectores_actualizados`, NO `vectores_nuevos`). Éxito = `vectores_nuevos = 0`.
> - Vector persistido como **BLOB** (SQLite = fuente de verdad). Reconstrucción con `np.frombuffer(blob, dtype='float32')`.
> - Índice **FAISS `IndexIDMap(IndexFlatIP(384))`** sobre vectores **L2-normalizados** (`faiss.normalize_L2`), mapeando `item_id` nativo. **Reconstruible** desde SQLite; persistir en `data/faiss.index`.
> Devuelve SOLO un resumen: funciones, esquema, y cómo se reconstruye el índice.

## Archivos objetivo
- `src/gold.py`

## Definition of Done (medible, ver PRD)
- [ ] Document builder cumple §4 #1 (comentarios solo en stories; sin separadores vacíos).
- [ ] `gold_embeddings` guarda BLOB `float32`; `np.frombuffer` reconstruye el vector.
- [ ] Idempotencia por `text_hash`: reproceso → `vectores_nuevos = 0` (mutados se actualizan in-place, §2.2).
- [ ] FAISS `IndexIDMap(IndexFlatIP(384))` sobre vectores L2-normalizados, mapeando `item_id`.
- [ ] El índice FAISS se **reconstruye desde SQLite** (no diverge).

## Al terminar
Actualiza `docs/HEARTBEAT.md`: marca `gold` `✅`, anota modelo/dims/índice, fija siguiente paso (`search`) y añade línea a la bitácora.
