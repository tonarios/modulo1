---
name: build-bronze
description: Construye la capa Bronze (src/bronze.py) del pipeline Medallón HN — ingesta cruda append-only en bronze_raw_payloads, guarda la semilla de IDs de la llamada inicial y soporta re-ingesta *seeded* con batch_id nuevo. Úsala tras build-infra. Delega la implementación a un subagente.
---

# Skill: build-bronze

## Objetivo
Implementar la **Capa Bronze** (almacenamiento de payloads crudos + semilla reproducible). Ver `docs/PRD.md §4 (Bronze)`, §2.1 (scope) y §2.2 (idempotencia/reproducibilidad *seeded*).

## Precondición (gate)
- `build-infra` en estado `✅` en `docs/HEARTBEAT.md` (config + http_client disponibles).

## Protocolo de ejecución — DELEGAR A SUBAGENTE
Lanza un subagente `general-purpose` con este encargo:

> Implementa la capa Bronze del pipeline Medallón HN según `docs/PRD.md §4 Bronze`, §2.1 y §2.2. Usa `src/config.py` y `src/http_client.py`.
> Archivo objetivo: `src/bronze.py`.
> Requisitos:
> - Crea la tabla `bronze_raw_payloads` con el esquema EXACTO de §4 (id autoincrement, batch_id, source_endpoint, raw_item_id, payload_json, ingested_at UTC).
> - `ingest(batch_id)`: llama las listas iniciales (`topstories`/`askstories`/`jobstories`, primeras 50 c/u), **persiste la semilla de IDs** como payload en Bronze, y cascada el detalle de cada `item/{id}` + primeros 5 comentarios raíz de stories/asks. **Append-only**, todo bajo el `batch_id` dado. Ítems `null` se descartan.
> - `reingest_seed(source_batch_id)`: relee la **semilla de IDs** persistida de `source_batch_id`, genera un **`batch_id` NUEVO**, y **re-llama la API en vivo** para el detalle (§2.2 Reproducibilidad *seeded*). Mismos `raw_item_id`, nuevo `batch_id`.
> - Bronze NO se somete a idempotencia: siempre crece.
> Devuelve SOLO un resumen: firmas, esquema creado y cómo se dispara ingesta/re-ingesta.

## Archivos objetivo
- `src/bronze.py`

## Definition of Done (medible, ver PRD)
- [ ] Tabla `bronze_raw_payloads` con el esquema exacto de §4.
- [ ] Ingesta **append-only**; cada corrida escribe un `batch_id` distinto.
- [ ] Se **persiste la semilla** (listas de IDs top/ask/job) como payload Bronze.
- [ ] `reingest_seed` relee la semilla y **re-llama la API en vivo** generando un `batch_id` nuevo (§2.2).
- [ ] Ítems `null` de la API se descartan sin abortar el lote.

## Al terminar
Actualiza `docs/HEARTBEAT.md`: marca `bronze` `✅`, anota firmas y esquema, fija siguiente paso (`silver`) y añade línea a la bitácora.
