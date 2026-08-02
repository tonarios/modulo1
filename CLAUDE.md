# CLAUDE.md — Orquestador del Pipeline Medallón (Hacker News)

> **Este archivo es un orquestador *lean*. NO duplica el diseño.**
> La **fuente de verdad del diseño es [`docs/PRD.md`](docs/PRD.md)**. El estado vivo del avance es [`docs/HEARTBEAT.md`](docs/HEARTBEAT.md).

## 1. Qué es este repo
Arnés de desarrollo para construir el **Pipeline Medallón (Bronze / Silver / Gold) sobre la API de Hacker News**, con validación de calidad (Pydantic v2), idempotencia por clave natural y búsqueda semántica (embeddings + FAISS). Detalle completo en `docs/PRD.md`.

## 2. Rol del orquestador (tu rol en el hilo principal)
Aquí **coordinas, no implementas inline**. Para cada capa del sistema:
1. **Lee** el estado en `docs/HEARTBEAT.md` (el hook `SessionStart` te lo inyecta al abrir sesión).
2. **Verifica el gate**: la capa previa en el DAG debe estar `✅` (DoD cumplido + heartbeat actualizado).
3. **Invoca la skill** de la capa (tabla §4). Cada skill **delega a un subagente** que construye la capa en contexto aislado y regresa un **resumen**.
4. **No traigas** el detalle de implementación al hilo principal — solo el resumen. Mantén el orquestador limpio.
5. **Cierra el gate**: actualiza `docs/HEARTBEAT.md` antes de pasar a la siguiente capa.

## 3. DAG de construcción — secuencial, gate duro por capa
```
infra → bronze → silver → gold → search → tests → package → assemble
```
Cada flecha es un **gate duro**: no inicies una capa hasta que la anterior esté `✅` en el heartbeat. Sin excepciones.

## 4. Skills (una por capa Medallón — en `.claude/skills/`)
| # | Skill | Construye | Referencia PRD |
|---|-------|-----------|----------------|
| 1 | `build-infra` | `src/config.py`, `src/http_client.py` (timeout, reintentos, backoff, manejo `null`, PRAGMA FK) | §2.2, §5 |
| 2 | `build-bronze` | `src/bronze.py` — ingesta cruda append-only + semilla de IDs + re-ingesta *seeded* | §4 Bronze, §2.1/§2.2 |
| 3 | `build-silver` | `src/silver.py` — modelos Pydantic v2, UPSERT, cuarentena, umbral 20 % | §4 Silver |
| 4 | `build-gold` | `src/gold.py` — document builder, embeddings BLOB, `text_hash`, FAISS `IndexIDMap` | §4 Gold |
| 5 | `build-search` | `src/search.py` — `semantic_search(query, top_k=3)` coseno | §4 Gold #4 |
| 6 | `build-tests` | `tests/` — conftest, fixtures mock, pruebas §6 (sin API) | §6 pytest |
| 7 | `package-docker` | `Dockerfile`, `docker-compose.yml`, `requirements.txt` (versiones `==`) | §5 |
| 8 | `assemble-cli-notebook` | `main.py` (CLI) + `notebook/pipeline.ipynb` — integración final | §5, §6 protocolo |

## 5. Protocolo Heartbeat
- **Al iniciar sesión:** el hook `SessionStart` inyecta `docs/HEARTBEAT.md`. Léelo antes de actuar.
- **Al cerrar cada capa:** actualiza `docs/HEARTBEAT.md` (estado de la capa, decisiones tomadas, siguiente paso) **antes** de pasar el gate. El hook `Stop` te lo recuerda al terminar el turno.
- El heartbeat es la memoria entre sesiones: si dudas de dónde vas, es la autoridad.

## 6. Invariantes del proyecto (resumen — el detalle está en el PRD)
- **Idempotencia = conteo estable *seeded* (§2.2):** la 2ª corrida reusa la semilla de IDs de la 1ª, **re-llama la API** en vivo y escribe un **`batch_id` nuevo**. Éxito = Silver `filas_nuevas = 0` y Gold `vectores_nuevos = 0` (los vectores mutados se **actualizan in-place**, no duplican).
- **Bronze append-only:** un `batch_id` por ingesta; nunca se somete al criterio de idempotencia (§4).
- **Silver:** Pydantic v2, `UPSERT ... ON CONFLICT DO UPDATE`, `PRAGMA foreign_keys = ON`, stories antes que comments, umbral de cuarentena 20 % → exit ≠ 0 (§4).
- **Gold:** SQLite es la fuente de verdad (BLOB `float32`); FAISS `IndexIDMap(IndexFlatIP(384))` sobre vectores **L2-normalizados** (coseno), reconstruible desde SQLite (§4).
- **Reproducibilidad:** `requirements.txt` con versiones **fijas** (`==`) (§5).

## 7. Regla de oro
**Nunca implementes una capa directamente en este hilo.** Siempre: skill → subagente → resumen → gate → heartbeat. Así el orquestador se mantiene *lean*.
