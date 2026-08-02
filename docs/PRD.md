# 📄 Product Requirement Document (PRD)

**Proyecto:** Pipeline Medallón de Ingesta, Calidad y Búsqueda Semántica sobre Hacker News API

**Rol:** Lead Data Engineering Project Manager

**Fecha:** Julio 2026

**Estado:** En Revisión Técnica (decisiones de diseño cerradas)

**Entorno de Despliegue:** Local / Contenedores Docker (SQLite + FAISS)

---

## 1. Visión General del Producto

El objetivo de este producto de datos es construir e implementar un pipeline ELT/ETL local bajo la **Arquitectura Medallón (Bronze, Silver, Gold)**. El sistema consumirá datos públicos en tiempo real desde la API oficial de Hacker News (alojada en Firebase), validará su calidad, garantizará procesamiento idempotente por clave natural y creará un motor local de búsqueda semántica mediante embeddings y un índice vectorial FAISS.

El sistema estará completamente aislable y reproducible en cualquier entorno mediante **Docker** y **Docker Compose**, ofreciendo una interfaz por comandos (CLI) automatizada y una interfaz interactiva en **Jupyter Notebook**.

---

## 2. Alcance y Límites del Proyecto

### 2.1 Fuentes de Datos (Scope de Ingesta)

1. **Historias Destacadas (`topstories.json`):** Primeras 50 historias.
2. **Preguntas a la Comunidad (`askstories.json`):** Primeras 50 historias.
3. **Ofertas de Empleo (`jobstories.json`):** Primeras 50 publicaciones.
4. **Comentarios (`item/{id}.json`):** Primeros 5 comentarios de nivel raíz (`kids`) por cada historia extraída en *topstories* y *askstories*.

### 2.2 Requisitos No Funcionales

* **Sin Autenticación:** La fuente es pública e interactúa mediante HTTPS GET simple.
* **Idempotencia (Silver/Gold) = sin duplicados por clave natural:** La segunda ingesta del mismo conjunto de ítems hacia Silver y Gold **no debe duplicar filas ni vectores** por clave natural `id`. Criterio de éxito medible: `filas_nuevas_insertadas = 0` en Silver (el UPSERT actualiza, no inserta) y **cero `item_id` duplicados** (`vectores_nuevos = 0`) en Gold. La idempotencia **no aplica a Bronze**, que es *append-only* por diseño: cada ingesta añade filas bajo un `batch_id` **nuevo** (ver §4 Bronze). La medición de "filas nuevas" se realiza contando *net-new* mediante `INSERT ... ON CONFLICT ... RETURNING` o comparación de `COUNT(*)` antes/después, **no** con `changes()` (que no distingue INSERT de UPDATE).
    * **Nota sobre Gold (conteo estable, no cero-trabajo):** si el texto consolidado de un ítem cambió entre corridas (contenido volátil de HN), ese ítem **se re-embebe** y su vector se **actualiza in-place** por `item_id` — esto es correcto y **no** cuenta como duplicado. Éxito = `vectores_nuevos = 0`, admitiendo `vectores_actualizados ≥ 0`.
* **Reproducibilidad vía semilla guardada:** Dado que la API de Hacker News es **volátil** (el orden de `topstories`, los `score` y los `kids` mutan entre llamadas), la segunda corrida **no** re-descubre qué ítems traer: **reusa la lista de IDs de la llamada inicial** (`topstories`/`askstories`/`jobstories`) persistida en Bronze por la primera corrida. Esto **fija el conjunto de ítems** (misma semilla), mientras que la **cascada** que baja el detalle de cada `item/{id}` y sus comentarios **sí vuelve a llamar la API en vivo**. Así Bronze crece con payloads frescos reales (nuevo `batch_id`) sobre el mismo universo de IDs, y Silver/Gold absorben la re-ingesta sin duplicar. Como el contenido puede mutar, el criterio de idempotencia es *conteo estable*, no *cero re-embebido*.
* **Resiliencia de Red:** Toda llamada HTTP debe usar `timeout` explícito (p. ej. 10 s), **reintentos con backoff exponencial** (p. ej. 3 intentos) ante errores 5xx/timeout, y manejar el caso en que la API devuelve `null` (ítems borrados o inexistentes en HN) descartando el ítem sin abortar el lote.
* **Persistencia Única:** Base de datos relacional local **SQLite** (`data/medallion.db`) montada sobre un volumen de Docker. Las claves foráneas deben habilitarse explícitamente por conexión (`PRAGMA foreign_keys = ON`, desactivadas por defecto en SQLite).
* **Cero Scraping Externo:** Los embeddings se generarán exclusivamente con los campos de texto nativos devueltos por la API de Hacker News (`title`, `text` de historias/comentarios).

---

## 3. Arquitectura del Pipeline (Capas Medallón)

```
[Hacker News Firebase API]
         │
         ▼ (HTTP GET Raw JSON)
┌────────────────────────────────────────────────────────┐
│ 🟤 CAPA BRONZE (Raw Payload Storage)                   │
│ Table: bronze_raw_payloads                             │
└────────────────────────┬───────────────────────────────┘
                         │
                         ▼ (Pydantic Quality Validation)
┌────────────────────────────────────────────────────────┐
│ ⚪ CAPA SILVER (Clean & Typed Relational Model)        │
│ ├─ silver_stories (UPSERT by id)                       │
│ ├─ silver_jobs    (UPSERT by id)                       │
│ ├─ silver_comments(UPSERT by id)                       │
│ └─ silver_quarantine (Failed records & reasons)        │
└────────────────────────┬───────────────────────────────┘
                         │
                         ▼ (Text Concatenation & Vectorization)
┌────────────────────────────────────────────────────────┐
│ 🟡 CAPA GOLD (Vector Search & Embeddings)              │
│ ├─ gold_embeddings (SQLite = fuente de verdad, BLOB)   │
│ └─ FAISS IndexIDMap (persistido en data/faiss.index,   │
│    reconstruible desde SQLite)                         │
└────────────────────────────────────────────────────────┘

```

---

## 4. Especificación Detallada de Capas y Tablas

### 🟤 Capa Bronze (Datos Crudos con Historial)

Guarda cada payload JSON intacto tal como viene de la API, agregando metadatos de auditabilidad. Almacena también el payload de la **llamada inicial** (las listas de IDs de `topstories`/`askstories`/`jobstories`), que actúa como **semilla reproducible**: la segunda corrida relee esa lista de IDs desde Bronze para fijar el conjunto de ítems, y re-llama la API en vivo para el detalle de cada ítem, escribiendo un `batch_id` nuevo.

* **Estrategia:** Registro acumulativo append-only. **Cada ingesta genera su propio `batch_id`** (`batch_001`, `batch_002`, …) y añade filas nuevas, incluso cuando re-ingiere el mismo universo de IDs; distintos `batch_id` pueden apuntar a los mismos `raw_item_id`. Bronze **no** se somete al criterio de idempotencia.
* **Esquema de Tabla:** `bronze_raw_payloads`

| Campo | Tipo | Descripción |
| --- | --- | --- |
| `id` | INTEGER PRIMARY KEY AUTOINCREMENT | Identificador secuencial interno |
| `batch_id` | TEXT | UUID o timestamp del lote de ejecución (ej. `batch_20260721_120000`) |
| `source_endpoint` | TEXT | Nombre del endpoint fuente (`topstories`, `askstories`, `jobstories`, `item_comment`) |
| `raw_item_id` | INTEGER | ID nativo asignado por Hacker News |
| `payload_json` | TEXT | Payload JSON crudo en formato string/text |
| `ingested_at` | TIMESTAMP | Fecha y hora UTC exacta de ingesta |

---

### ⚪ Capa Silver (Calidad, Tipado e Idempotencia)

Procesa el JSON crudo de Bronze, parsea y valida con **Pydantic v2**. Si el registro es válido, aplica un **UPSERT real** (`INSERT ... ON CONFLICT(id) DO UPDATE SET ...`) sobre la tabla correspondiente usando la clave natural `id`. Si falla, lo desplaza a cuarentena.

> **Nota de diseño:** se usa `ON CONFLICT DO UPDATE` en lugar de `INSERT OR REPLACE`. `INSERT OR REPLACE` borra y reinserta la fila, lo que (a) dispararía borrados en cascada sobre `silver_comments` vía FK y (b) resetearía columnas con `DEFAULT` no presentes en el nuevo payload. El UPSERT preserva la fila y actualiza solo los campos indicados.

#### 1. Validaciones Pydantic (Data Quality Contracts)

* **`StoryModel`**: Requiere `id`, `by`, `title`, `type` (`story`). Opcionales: `text`, `score`, `kids`, `url`.
* **`JobModel`**: Requiere `id`, `by`, `title`, `type` (`job`).
* **`CommentModel`**: Requiere `id`, `by`, `text`, `parent`, `type` (`comment`).
* **Validador global:** Si un registro no cumple los tipos o le faltan campos obligatorios, Pydantic genera una excepción `ValidationError`.

#### 2. Esquema de Tablas Silver

* **`silver_stories`**

| Campo | Tipo | Restricción |
| --- | --- | --- |
| `id` | INTEGER | **PRIMARY KEY** (Natural Key) |
| `by` | TEXT | NOT NULL |
| `title` | TEXT | NOT NULL |
| `text` | TEXT | NULLABLE |
| `url` | TEXT | NULLABLE |
| `score` | INTEGER | DEFAULT 0 |
| `time` | INTEGER | Timestamp UNIX original de HN (NULLABLE) |
| `descendants` | INTEGER | Nº total de comentarios según HN (NULLABLE) |
| `source_category` | TEXT | `top` o `ask` |
| `source_batch_id` | TEXT | Linaje: `batch_id` de Bronze del que proviene |
| `processed_at` | TIMESTAMP | NOT NULL |

* **`silver_jobs`**

| Campo | Tipo | Restricción |
| --- | --- | --- |
| `id` | INTEGER | **PRIMARY KEY** (Natural Key) |
| `by` | TEXT | NOT NULL |
| `title` | TEXT | NOT NULL |
| `url` | TEXT | NULLABLE |
| `time` | INTEGER | Timestamp UNIX original de HN (NULLABLE) |
| `source_batch_id` | TEXT | Linaje: `batch_id` de Bronze del que proviene |
| `processed_at` | TIMESTAMP | NOT NULL |

* **`silver_comments`**

| Campo | Tipo | Restricción |
| --- | --- | --- |
| `id` | INTEGER | **PRIMARY KEY** (Natural Key) |
| `parent_story_id` | INTEGER | FOREIGN KEY -> `silver_stories(id)` |
| `by` | TEXT | NOT NULL |
| `text` | TEXT | NOT NULL |
| `time` | INTEGER | Timestamp UNIX original de HN (NULLABLE) |
| `source_batch_id` | TEXT | Linaje: `batch_id` de Bronze del que proviene |
| `processed_at` | TIMESTAMP | NOT NULL |

> **Orden de carga y FK:** solo se ingieren comentarios de **nivel raíz** (`kids` directos de la story), por lo que `parent_story_id` se deriva mapeando el `parent` del comentario a la story de origen. Las stories deben insertarse **antes** que sus comentarios en el mismo pase de Silver para no violar la FK (con `PRAGMA foreign_keys = ON`).

* **`silver_quarantine` (Registros Rechazados)**

| Campo | Tipo | Descripción |
| --- | --- | --- |
| `id` | INTEGER PRIMARY KEY AUTOINCREMENT | ID del rechazo |
| `raw_item_id` | INTEGER | ID del ítem fallido |
| `source_endpoint` | TEXT | Endpoint de origen |
| `error_reason` | TEXT | Traceback/Mensaje de error dictado por Pydantic |
| `failed_payload` | TEXT | JSON crudo que causó el fallo |
| `quarantined_at` | TIMESTAMP | Timestamp del descarte |

#### 3. Contrato de Calidad (Umbral de Cuarentena)

* El pipeline registra la métrica `tasa_cuarentena = registros_cuarentena / registros_procesados` por lote.
* **Umbral duro:** si `tasa_cuarentena > 20 %`, el pipeline emite un log de nivel `ERROR` y termina con código de salida distinto de cero (fallo de calidad), evitando propagar un lote degradado a Gold.
* Ítems que la API devuelve como `null` (borrados) se descartan **sin** contar como cuarentena (no son fallos de validación).

---

### 🟡 Capa Gold (Vectorización y Búsqueda Semántica)

Construye representaciones vectoriales para habilitar la búsqueda por contexto semántico sobre las publicaciones.

#### 1. Consolidación de Texto (*Document Builder*)

Para cada historia en `silver_stories` u oferta en `silver_jobs`, se compone un texto consolidado:

```
Documento = título + " " + (texto_publicación si existe) + " " + (concatenación de textos de comentarios raíz, solo para stories)
```

* Los campos ausentes (`text` nulo) se omiten sin insertar separadores vacíos.
* La suma de comentarios aplica **solo a stories**; los `job` no tienen comentarios en el scope, por lo que su documento es `título + texto`.

#### 2. Modelo de Embeddings

* **Modelo:** `sentence-transformers/all-MiniLM-L6-v2` (384 dimensiones, optimizado para CPU).

#### 3. Esquema de Tabla `gold_embeddings`

| Campo | Tipo | Restricción |
| --- | --- | --- |
| `item_id` | INTEGER | **PRIMARY KEY** (Natural Key del Story/Job) |
| `entity_type` | TEXT | `story` o `job` |
| `consolidated_text` | TEXT | Texto completo que fue procesado |
| `text_hash` | TEXT | Hash (SHA-256) de `consolidated_text`; permite saltar la re-embebición si el texto no cambió (soporta idempotencia de Gold) |
| `embedding_vector` | BLOB | Arreglo `float32` de 384 dimensiones, serializado con `np.ndarray.astype('float32').tobytes()`. Reconstrucción: `np.frombuffer(blob, dtype='float32')` |
| `updated_at` | TIMESTAMP | NOT NULL |

> **Decisión:** el vector se persiste como `BLOB` (no JSON) por ser ~4× más compacto y de parseo directo. SQLite es la **fuente de verdad** de los vectores; el índice FAISS se **reconstruye** desde esta tabla, garantizando que el índice y la BD nunca divergen.
> **Idempotencia de Gold (conteo estable, no cero-trabajo):** en la segunda corrida, `gold_embeddings` **no gana filas nuevas** por `item_id` (PRIMARY KEY natural). Si `text_hash` coincide con el almacenado, se **salta** la re-embebición. Si el contenido mutó (API volátil) y `text_hash` cambió, el embedding se **regenera y actualiza in-place** por `item_id` (UPSERT `ON CONFLICT(item_id) DO UPDATE`) — cuenta como `vectores_actualizados`, **no** como `vectores_nuevos`. Éxito de idempotencia = `vectores_nuevos = 0` (sin `item_id` duplicados), admitiendo `vectores_actualizados ≥ 0`.

#### 4. Índice Vectorial (FAISS)

* **Tipo de Índice:** `faiss.IndexIDMap(faiss.IndexFlatIP(384))`.
* **Métrica:** producto interno (`IndexFlatIP`) sobre vectores **L2-normalizados** (`faiss.normalize_L2`), equivalente a **similitud coseno**, que es la métrica para la que `all-MiniLM-L6-v2` fue entrenado. La normalización debe aplicarse tanto a los vectores del corpus como al vector de la `query`.
* **Mapeo:** `IndexIDMap` asocia cada vector directamente al `item_id` nativo de HN. Se evita mantener una lista posicional paralela `[posicion_faiss -> item_id]`, frágil ante borrados o reindexaciones.
* **Función de Búsqueda Semántica (`semantic_search`):**
* **Input:** `query` (str), `top_k` (int, default=3)
* **Proceso:** Genera embedding de `query` -> `normalize_L2` -> Consulta el índice FAISS -> Trae top-`top_k` `item_id` -> Recupera título/URL/tipo desde SQLite.
* **Output:** Estructura de resultados con `item_id`, título, URL, `entity_type` y score de similitud coseno (mayor = más relevante).

---

## 5. Entregables y Estructura del Repositorio

> **Reproducibilidad:** `requirements.txt` debe **fijar versiones exactas** (`==`) de todas las dependencias críticas —`pydantic` (v2.x), `sentence-transformers`, `faiss-cpu`, `numpy`— para garantizar builds Docker deterministas. La diferencia entre Pydantic v1 y v2 es relevante: este PRD asume la API de validación de **v2**.

El proyecto se estructurará en la siguiente arquitectura de archivos:

```text
├── docker-compose.yml
├── Dockerfile
├── requirements.txt
├── README.md
├── data/                       # Volumen persistente SQLite/FAISS
│   ├── medallion.db
│   └── faiss.index             # Índice FAISS persistido en disco
├── src/
│   ├── __init__.py
│   ├── config.py               # Configuración de rutas y endpoints
│   ├── http_client.py          # Cliente HTTP con timeout, reintentos y backoff
│   ├── bronze.py               # Módulo de Extracción e Ingesta Cruda
│   ├── silver.py               # Modelos Pydantic, Validación y UPSERT
│   ├── gold.py                 # Generación de Embeddings e Indización FAISS
│   └── search.py               # Función de Búsqueda Semántica
├── tests/
│   ├── conftest.py             # Fixtures: DB temporal, payloads HN mockeados
│   ├── test_silver.py          # Validación Pydantic (ok/malformado) e idempotencia UPSERT
│   ├── test_gold.py            # Reconstrucción de embeddings y no-regeneración por hash
│   └── fixtures/               # Payloads JSON de ejemplo (no dependen de la API)
├── main.py                     # Script CLI (Ejecución del Pipeline)
└── notebook/
    └── pipeline.ipynb          # Jupyter Notebook interactivo

```

---

## 6. Criterios de Aceptación y Protocolo de Pruebas

Para dar el proyecto como completado, el pipeline debe pasar el siguiente flujo de validación en dos ejecuciones seguidas:

### 🧪 Protocolo de Demostración de Idempotencia

1. **Primera Ejecución (`batch_001`):**
* Se ejecuta `python main.py --batch batch_001`.
* La llamada inicial (`topstories`/`askstories`/`jobstories`) devuelve las listas de IDs, que se **persisten en Bronze** como semilla; luego se cascada el detalle de cada ítem y sus comentarios.
* **Resultado esperado:**
* `bronze_raw_payloads`: +N filas crudas bajo `batch_001` (incluida la semilla de IDs).
* `silver_stories` / `silver_jobs` / `silver_comments`: Registros insertados.
* Log en consola: `Nuevas filas procesadas en Silver: X`.

2. **Segunda Ejecución (re-ingesta *seeded*, `batch_002`):**
* Se ejecuta la re-ingesta reusando la **semilla de IDs guardada** por `batch_001` (p. ej. `python main.py --reingest-seed batch_001`), que escribe un **`batch_id` nuevo** (`batch_002`). La semilla fija *qué* ítems se traen; la cascada de detalle/comentarios **vuelve a llamar la API en vivo**.
* **Resultado esperado:**
* `bronze_raw_payloads`: **+M filas nuevas bajo `batch_002`** (append-only; mismos `raw_item_id`, `batch_id` nuevo). Bronze crece por diseño.
* `silver_stories` / `silver_jobs` / `silver_comments`: **`filas_nuevas_insertadas = 0`** — conteo estable por clave natural (UPSERT `ON CONFLICT DO UPDATE` actualiza campos volátiles como `score`, no duplica).
* `gold_embeddings`: **`vectores_nuevos = 0`** (sin `item_id` duplicados). Los ítems cuyo `text_hash` no cambió se saltan; los que mutaron se **actualizan in-place** (`vectores_actualizados ≥ 0`), sin agregar filas.

3. **Prueba de Búsqueda Semántica:**
* Ejecución en script CLI o Jupyter Notebook del comando:
```python
semantic_search("startup funding and python developers", top_k=3)

```

* **Resultado esperado:** Retorno de una tabla o JSON estructurado con el título, URL, tipo de ítem y puntaje de **similitud coseno** de las 3 publicaciones más relevantes.

---

### 🧪 Pruebas Automatizadas (`pytest`)

Independientes de la API (usan payloads mockeados en `tests/fixtures/`), ejecutables con `pytest` y en el pipeline de CI:

1. **Validación Silver:** payloads válidos pasan; payloads malformados (campos faltantes, tipos incorrectos) van a `silver_quarantine` con su `error_reason`.
2. **Idempotencia UPSERT:** insertar el mismo registro dos veces deja `COUNT(*)` constante y actualiza (no duplica) los campos.
3. **Reconstrucción de embeddings:** `np.frombuffer(blob, dtype='float32')` recupera el vector original; el índice FAISS reconstruido desde SQLite devuelve los mismos IDs.
4. **No-regeneración / actualización por hash:** un reproceso con `text_hash` idéntico **salta** la re-embebición; con `text_hash` distinto **actualiza el vector in-place** por `item_id` (sin agregar fila). En ambos casos `vectores_nuevos = 0`.
5. **Umbral de cuarentena:** un lote con `tasa_cuarentena > 20 %` hace fallar el pipeline con código de salida distinto de cero.
