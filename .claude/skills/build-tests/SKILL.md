---
name: build-tests
description: Construye la suite de pruebas (tests/) del pipeline Medallón HN — conftest con fixtures de DB temporal y payloads HN mockeados, y las 5 pruebas del PRD §6 (validación Silver, idempotencia UPSERT, reconstrucción de embeddings, no-regeneración por hash, umbral de cuarentena), todas independientes de la API. Úsala tras build-search. Delega la implementación a un subagente.
---

# Skill: build-tests

## Objetivo
Implementar las **pruebas automatizadas** independientes de la API. Ver `docs/PRD.md §6 (pytest)`.

## Precondición (gate)
- `build-search` en estado `✅` en `docs/HEARTBEAT.md` (las 5 capas de dominio existen y son testeables).

## Protocolo de ejecución — DELEGAR A SUBAGENTE
Lanza un subagente `general-purpose` con este encargo:

> Implementa la suite de pruebas del pipeline Medallón HN según `docs/PRD.md §6 (pytest)`. **Ninguna prueba llama a la API**: usa payloads mockeados en `tests/fixtures/`.
> Archivos objetivo:
> - `tests/conftest.py`: fixtures de DB SQLite temporal y payloads HN mockeados (válidos y malformados).
> - `tests/fixtures/`: JSON de ejemplo (stories/jobs/comments válidos + rotos).
> - `tests/test_silver.py`: (1) payloads válidos pasan, malformados → `silver_quarantine` con `error_reason`; (2) idempotencia UPSERT: insertar el mismo registro 2× deja `COUNT(*)` constante y **actualiza** (no duplica); (5) lote con `tasa_cuarentena > 20 %` → exit code ≠ 0.
> - `tests/test_gold.py`: (3) `np.frombuffer(blob, dtype='float32')` recupera el vector; el índice FAISS reconstruido desde SQLite devuelve los mismos IDs; (4) reproceso con `text_hash` idéntico → `vectores_nuevos = 0` (y con hash distinto, actualiza in-place sin agregar fila).
> Devuelve SOLO un resumen: pruebas creadas, cómo correr `pytest`, y resultado (verde/rojo).

## Archivos objetivo
- `tests/conftest.py`, `tests/test_silver.py`, `tests/test_gold.py`, `tests/fixtures/`

## Definition of Done (medible, ver PRD §6)
- [ ] Validación Silver: válidos pasan; malformados → cuarentena con `error_reason`.
- [ ] Idempotencia UPSERT: `COUNT(*)` constante al reinsertar; actualiza sin duplicar.
- [ ] Reconstrucción de embeddings: `np.frombuffer` recupera el vector; FAISS desde SQLite da los mismos IDs.
- [ ] No-regeneración/actualización por hash: `vectores_nuevos = 0`.
- [ ] Umbral de cuarentena `> 20 %` hace fallar el pipeline (exit ≠ 0).
- [ ] `pytest` corre en verde **sin** tocar la API.

## Al terminar
Actualiza `docs/HEARTBEAT.md`: marca `tests` `✅`, anota cobertura y resultado de `pytest`, fija siguiente paso (`package`) y añade línea a la bitácora.
