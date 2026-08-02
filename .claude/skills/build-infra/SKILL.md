---
name: build-infra
description: Construye la capa de infraestructura (src/config.py + src/http_client.py) del pipeline Medallón HN — configuración central de rutas/endpoints y cliente HTTP resiliente con timeout, reintentos y backoff exponencial. Úsala como PRIMERA capa del DAG. Delega la implementación a un subagente.
---

# Skill: build-infra

## Objetivo
Implementar la **infraestructura base** del pipeline: configuración central y cliente HTTP resiliente. Ver `docs/PRD.md §2.2` (resiliencia de red, persistencia) y §5 (estructura).

## Precondición (gate)
- Ninguna. Es la **primera** capa del DAG.

## Protocolo de ejecución — DELEGAR A SUBAGENTE
Lanza un subagente `general-purpose` con este encargo (no implementes en el hilo principal):

> Implementa la infraestructura del pipeline Medallón HN según `docs/PRD.md §2.2` y §5.
> Archivos objetivo:
> - `src/config.py`: rutas (`data/medallion.db`, `data/faiss.index`), URLs de endpoints HN (`topstories`, `askstories`, `jobstories`, `item/{id}`), constantes (top-N=50, comentarios raíz=5), parámetros de red (timeout=10s, 3 reintentos), un helper `get_connection()` que abre SQLite con `PRAGMA foreign_keys = ON`.
> - `src/http_client.py`: `get_json(url)` con `timeout` explícito, **reintentos con backoff exponencial** (3 intentos) ante 5xx/timeout, y manejo del caso `null` (retorna `None` sin abortar).
> - `src/__init__.py` vacío.
> Devuelve SOLO un resumen: archivos creados, firmas públicas y cómo se prueba un GET.

Trae al hilo principal únicamente el resumen.

## Archivos objetivo
- `src/config.py`, `src/http_client.py`, `src/__init__.py`

## Definition of Done (medible, ver PRD)
- [ ] `config.py` centraliza rutas, endpoints y constantes del scope (§2.1).
- [ ] `get_connection()` habilita `PRAGMA foreign_keys = ON` por conexión (§2.2).
- [ ] `http_client.get_json` usa `timeout` explícito + 3 reintentos con **backoff exponencial** ante 5xx/timeout (§2.2).
- [ ] Un ítem que la API devuelve como `null` se maneja devolviendo `None` sin lanzar excepción (§2.2).

## Al terminar
Actualiza `docs/HEARTBEAT.md`: marca `infra` `✅`, anota firmas públicas expuestas y fija el siguiente paso (`bronze`). Añade una línea a la bitácora.
