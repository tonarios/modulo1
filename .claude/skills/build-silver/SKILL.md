---
name: build-silver
description: Construye la capa Silver (src/silver.py) del pipeline Medallón HN — modelos Pydantic v2 (Story/Job/Comment), UPSERT idempotente ON CONFLICT DO UPDATE, tabla silver_quarantine y umbral de cuarentena del 20%. Úsala tras build-bronze. Delega la implementación a un subagente.
---

# Skill: build-silver

## Objetivo
Implementar la **Capa Silver** (calidad, tipado e idempotencia). Ver `docs/PRD.md §4 (Silver)`.

## Precondición (gate)
- `build-bronze` en estado `✅` en `docs/HEARTBEAT.md` (hay payloads crudos que procesar).

## Protocolo de ejecución — DELEGAR A SUBAGENTE
Lanza un subagente `general-purpose` con este encargo:

> Implementa la capa Silver del pipeline Medallón HN según `docs/PRD.md §4 Silver`. Lee de `bronze_raw_payloads` por `batch_id`. Usa `src/config.py` (`get_connection` con `PRAGMA foreign_keys = ON`).
> Archivo objetivo: `src/silver.py`.
> Requisitos:
> - Modelos **Pydantic v2**: `StoryModel` (req id, by, title, type=story), `JobModel` (req id, by, title, type=job), `CommentModel` (req id, by, text, parent, type=comment) — campos opcionales según §4.
> - Tablas `silver_stories`, `silver_jobs`, `silver_comments`, `silver_quarantine` con los esquemas EXACTOS de §4.
> - Registro válido → **UPSERT real** `INSERT ... ON CONFLICT(id) DO UPDATE SET ...` por clave natural `id` (NO `INSERT OR REPLACE`; ver nota de diseño §4).
> - Registro inválido (`ValidationError`) → fila en `silver_quarantine` con `error_reason` y `failed_payload`.
> - Orden de carga: **stories antes que comments** (FK `parent_story_id`); `parent_story_id` se deriva del `parent` del comentario raíz.
> - Métrica `tasa_cuarentena`; si `> 20 %` → log `ERROR` y exit code ≠ 0 (§4 #3). Ítems `null` NO cuentan como cuarentena.
> - `filas_nuevas` se mide como *net-new* (RETURNING o COUNT antes/después), **no** con `changes()`.
> Devuelve SOLO un resumen: modelos, tablas, y cómo se mide idempotencia.

## Archivos objetivo
- `src/silver.py`

## Definition of Done (medible, ver PRD)
- [ ] Modelos Pydantic v2 validan ok / rechazan malformados con `ValidationError`.
- [ ] UPSERT `ON CONFLICT(id) DO UPDATE` — reproceso deja `filas_nuevas = 0` (conteo estable, §2.2).
- [ ] Malformados caen en `silver_quarantine` con `error_reason`.
- [ ] Stories se insertan antes que comments; FK `parent_story_id` válida con `PRAGMA foreign_keys = ON`.
- [ ] `tasa_cuarentena > 20 %` → exit code ≠ 0 (§4 #3); ítems `null` no cuentan como cuarentena.

## Al terminar
Actualiza `docs/HEARTBEAT.md`: marca `silver` `✅`, anota decisiones (UPSERT, umbral), fija siguiente paso (`gold`) y añade línea a la bitácora.
