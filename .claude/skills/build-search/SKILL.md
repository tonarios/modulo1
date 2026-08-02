---
name: build-search
description: Construye el motor de búsqueda semántica (src/search.py) del pipeline Medallón HN — función semantic_search(query, top_k=3) que embebe la query, la L2-normaliza, consulta el índice FAISS y recupera título/URL/tipo/score coseno desde SQLite. Úsala tras build-gold. Delega la implementación a un subagente.
---

# Skill: build-search

## Objetivo
Implementar la **búsqueda semántica** sobre la capa Gold. Ver `docs/PRD.md §4 (Gold) #4`.

## Precondición (gate)
- `build-gold` en estado `✅` en `docs/HEARTBEAT.md` (existe `gold_embeddings` + índice FAISS).

## Protocolo de ejecución — DELEGAR A SUBAGENTE
Lanza un subagente `general-purpose` con este encargo:

> Implementa la búsqueda semántica del pipeline Medallón HN según `docs/PRD.md §4 Gold #4`. Reusa el modelo y el índice FAISS de `src/gold.py`.
> Archivo objetivo: `src/search.py`.
> Requisitos:
> - `semantic_search(query: str, top_k: int = 3)`.
> - Proceso: genera embedding de `query` → `faiss.normalize_L2` (misma normalización que el corpus) → consulta el índice FAISS `IndexIDMap` → obtiene top-`top_k` `item_id` → recupera título/URL/`entity_type` desde SQLite.
> - Output estructurado por resultado: `item_id`, título, URL, `entity_type`, y **score de similitud coseno** (mayor = más relevante).
> Devuelve SOLO un resumen: firma, forma del output y un ejemplo de invocación.

## Archivos objetivo
- `src/search.py`

## Definition of Done (medible, ver PRD)
- [ ] `semantic_search(query, top_k=3)` implementada.
- [ ] La `query` se **L2-normaliza** igual que el corpus antes de consultar FAISS.
- [ ] Recupera metadatos (título/URL/tipo) desde SQLite vía `item_id` del `IndexIDMap`.
- [ ] Retorna estructura con `item_id`, título, URL, `entity_type` y **score coseno**.
- [ ] `semantic_search("startup funding and python developers", top_k=3)` devuelve 3 resultados ordenados (§6 #3).

## Al terminar
Actualiza `docs/HEARTBEAT.md`: marca `search` `✅`, anota firma/output, fija siguiente paso (`tests`) y añade línea a la bitácora.
