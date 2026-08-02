# syntax=docker/dockerfile:1
# ============================================================================
# Pipeline Medallón Hacker News — imagen de ejecución determinista (PRD §5)
# Base slim con tag concreto. faiss-cpu 1.13.0 se instala vía rueda cp39-abi3
# manylinux_2_28 (compatible con CPython 3.11). numpy 2.0.2 y torch 2.5.1+cpu
# también traen ruedas cp311/linux — no se compila nada desde fuente.
# ============================================================================
FROM python:3.11-slim

# Entorno reproducible y silencioso.
ENV PYTHONDONTWRITEBYTECODE=1 \
    PYTHONUNBUFFERED=1 \
    PIP_NO_CACHE_DIR=1 \
    PIP_DISABLE_PIP_VERSION_CHECK=1 \
    # Caché de modelos de sentence-transformers/HF (persistible vía volumen).
    HF_HOME=/opt/hf-cache

WORKDIR /app

# 1) Dependencias primero: maximiza el cacheo de capas de Docker.
COPY requirements.txt .
RUN pip install --no-cache-dir -r requirements.txt

# 2) Código fuente y pruebas. Se copia todo el contexto (respetando
#    .dockerignore) para que main.py —que crea la capa `assemble`— quede
#    incluido automáticamente en cuanto exista, sin romper el build si aún no
#    está presente. src/ y tests/ ya existen y viajan en este mismo COPY.
COPY . .

# Directorio del volumen persistente (SQLite + FAISS). El montaje real lo
# provee docker-compose; aquí solo garantizamos que la ruta exista.
RUN mkdir -p /app/data
VOLUME ["/app/data"]

# ENTRYPOINT fijo + CMD por defecto: permite override limpio de argumentos,
# p.ej. `docker compose run pipeline --reingest-seed batch_001` (PRD §6).
# main.py lo entrega la capa `assemble`; el CMD solo se evalúa en runtime.
ENTRYPOINT ["python", "main.py"]
CMD ["--batch", "batch_001"]
