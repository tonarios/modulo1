# ============================================================================
# Pipeline Medallón Hacker News — Makefile
# Atajos para el flujo Docker (imagen reproducible, PRD §5) y el flujo local
# con uv. El protocolo de idempotencia §6 se demuestra con `make docker-e2e`.
# ============================================================================
COMPOSE ?= docker compose
SEARCH_QUERY ?= startup funding and python developers
TOP_K ?= 3
BATCH ?= batch_001

.DEFAULT_GOAL := help

.PHONY: help
help: ## Muestra esta ayuda
	@grep -E '^[a-zA-Z0-9_-]+:.*?## .*$$' $(MAKEFILE_LIST) \
		| sort \
		| awk 'BEGIN {FS = ":.*?## "}; {printf "  \033[36m%-18s\033[0m %s\n", $$1, $$2}'

# --- Docker -----------------------------------------------------------------
.PHONY: docker-build
docker-build: ## Construye la imagen (versiones fijas, sin CUDA)
	$(COMPOSE) build

.PHONY: docker-batch
docker-batch: ## 1ª ingesta en contenedor: bronze->silver->gold->FAISS
	$(COMPOSE) run --rm pipeline --batch $(BATCH)

.PHONY: docker-reingest
docker-reingest: ## 2ª ingesta seeded en contenedor (protocolo idempotencia §6)
	$(COMPOSE) run --rm pipeline --reingest-seed $(BATCH)

.PHONY: docker-search
docker-search: ## Búsqueda semántica en contenedor (SEARCH_QUERY, TOP_K)
	$(COMPOSE) run --rm pipeline --search "$(SEARCH_QUERY)" --top-k $(TOP_K)

.PHONY: docker-e2e
docker-e2e: docker-build clean-data ## Demo completa: build + las dos corridas (§6)
	@echo "==> [1/2] Primera ingesta (--batch $(BATCH))"
	$(COMPOSE) run --rm pipeline --batch $(BATCH)
	@echo "==> [2/2] Re-ingesta seeded (--reingest-seed $(BATCH))"
	$(COMPOSE) run --rm pipeline --reingest-seed $(BATCH)

.PHONY: docker-shell
docker-shell: ## Shell interactivo dentro de la imagen
	$(COMPOSE) run --rm --entrypoint bash pipeline

.PHONY: docker-down
docker-down: ## Detiene y limpia contenedores/redes del compose
	$(COMPOSE) down --remove-orphans

# --- Local (uv) -------------------------------------------------------------
.PHONY: sync
sync: ## Provisiona el entorno local con uv (Python 3.11 + deps ==)
	uv sync

.PHONY: batch
batch: ## 1ª ingesta local (uv)
	uv run python main.py --batch $(BATCH)

.PHONY: reingest
reingest: ## 2ª ingesta seeded local (uv)
	uv run python main.py --reingest-seed $(BATCH)

.PHONY: search
search: ## Búsqueda semántica local (uv)
	uv run python main.py --search "$(SEARCH_QUERY)" --top-k $(TOP_K)

.PHONY: test
test: ## Corre la suite de pruebas (§6) con uv, sin API
	uv run pytest -q

# --- Limpieza ---------------------------------------------------------------
.PHONY: clean-data
clean-data: ## Borra el estado persistente (SQLite + índice FAISS)
	rm -f data/medallion.db data/faiss.index

.PHONY: clean
clean: clean-data ## Limpieza total: estado + cachés de Python/pytest
	rm -rf .pytest_cache **/__pycache__ src/__pycache__ tests/__pycache__
