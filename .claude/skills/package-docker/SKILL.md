---
name: package-docker
description: Empaqueta el pipeline Medallón HN para ejecución reproducible — Dockerfile, docker-compose.yml con volumen persistente para data/ (SQLite + FAISS) y requirements.txt con versiones FIJAS (==) de pydantic v2, sentence-transformers, faiss-cpu y numpy. Úsala tras build-tests. Delega la implementación a un subagente.
---

# Skill: package-docker

## Objetivo
**Contenerizar** el pipeline para builds deterministas. Ver `docs/PRD.md §5 (reproducibilidad y estructura)` y §2.2 (persistencia).

## Precondición (gate)
- `build-tests` en estado `✅` en `docs/HEARTBEAT.md` (el sistema pasa pruebas antes de empaquetar).

## Protocolo de ejecución — DELEGAR A SUBAGENTE
Lanza un subagente `general-purpose` con este encargo:

> Empaqueta el pipeline Medallón HN según `docs/PRD.md §5` y §2.2.
> Archivos objetivo:
> - `requirements.txt`: **versiones fijas (`==`)** de todas las dependencias críticas — `pydantic` (2.x), `sentence-transformers`, `faiss-cpu`, `numpy`, más `requests` y `pytest`. Sin rangos.
> - `Dockerfile`: imagen Python slim, instala `requirements.txt`, copia `src/`, `main.py`, `tests/`.
> - `docker-compose.yml`: servicio del pipeline con **volumen persistente montado en `data/`** (SQLite `medallion.db` + `faiss.index`).
> Verifica que `docker compose build` es reproducible (no descarga versiones flotantes).
> Devuelve SOLO un resumen: versiones fijadas, comando de build/run y punto de montaje del volumen.

## Archivos objetivo
- `requirements.txt`, `Dockerfile`, `docker-compose.yml`

## Definition of Done (medible, ver PRD §5)
- [ ] `requirements.txt` con **todas** las deps críticas en `==` (build determinista).
- [ ] `Dockerfile` construye la imagen e instala deps fijadas.
- [ ] `docker-compose.yml` monta **volumen persistente** en `data/` (SQLite + FAISS sobreviven al contenedor).
- [ ] `docker compose build` no resuelve versiones flotantes.

## Al terminar
Actualiza `docs/HEARTBEAT.md`: marca `package` `✅`, anota versiones fijadas y comandos, fija siguiente paso (`assemble`) y añade línea a la bitácora.
