---
name: assemble-cli-notebook
description: Integración final del pipeline Medallón HN — main.py (CLI que orquesta bronze→silver→gold con --batch y --reingest-seed) y notebook/pipeline.ipynb (demo interactiva de semantic_search y del protocolo de idempotencia §6). Úsala como ÚLTIMA capa del DAG. Delega la implementación a un subagente.
---

# Skill: assemble-cli-notebook

## Objetivo
**Ensamblar** el sistema en una CLI y un notebook demostrable. Ver `docs/PRD.md §5 (main.py, notebook)` y §6 (protocolo de idempotencia y búsqueda).

## Precondición (gate)
- `package-docker` en estado `✅` en `docs/HEARTBEAT.md` (todas las capas y el empaquetado listos).

## Protocolo de ejecución — DELEGAR A SUBAGENTE
Lanza un subagente `general-purpose` con este encargo:

> Ensambla la integración final del pipeline Medallón HN según `docs/PRD.md §5` y §6. Reusa `src/bronze.py`, `src/silver.py`, `src/gold.py`, `src/search.py`.
> Archivos objetivo:
> - `main.py`: CLI con argparse. `--batch <id>` corre la 1ª ingesta completa (bronze→silver→gold) y loguea `Nuevas filas procesadas en Silver: X`. `--reingest-seed <batch>` corre la 2ª ingesta *seeded* (nuevo batch_id, re-llama API) y reporta `filas_nuevas` (Silver) y `vectores_nuevos` (Gold). Propaga exit code ≠ 0 si `tasa_cuarentena > 20 %`.
> - `notebook/pipeline.ipynb`: notebook interactivo que ejecuta el pipeline y demuestra `semantic_search("startup funding and python developers", top_k=3)` con salida estructurada (título/URL/tipo/score coseno).
> El protocolo §6 debe ser reproducible end-to-end: 1ª corrida inserta; 2ª *seeded* deja Silver `filas_nuevas=0` y Gold `vectores_nuevos=0`.
> Devuelve SOLO un resumen: comandos de la CLI, celdas clave del notebook y resultado de la demo de idempotencia.

## Archivos objetivo
- `main.py`, `notebook/pipeline.ipynb`

## Definition of Done (medible, ver PRD §6)
- [ ] `python main.py --batch batch_001` corre bronze→silver→gold y loguea filas procesadas.
- [ ] `python main.py --reingest-seed batch_001` genera `batch_002`, re-llama API, reporta Silver `filas_nuevas=0` y Gold `vectores_nuevos=0` (§2.2).
- [ ] `tasa_cuarentena > 20 %` propaga exit code ≠ 0.
- [ ] `notebook/pipeline.ipynb` demuestra `semantic_search(...)` con salida estructurada (§6 #3).

## Al terminar
Actualiza `docs/HEARTBEAT.md`: marca `assemble` `✅`, anota comandos y resultado del protocolo §6, y cierra la bitácora del build. **Todas las capas en `✅` = arnés cumplido.**
