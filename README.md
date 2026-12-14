# IMDb: pipeline end-to-end con Airflow, Databricks y Power BI

Pipeline de datos sobre los datasets públicos de IMDb (4 archivos, unas 134 millones de filas), desde la ingesta hasta un dashboard publicado. Lo armé para responder tres preguntas concretas:

1. ¿Qué directores tienen el mejor rating, exigiendo un mínimo de películas y de votos?
2. ¿Las películas son cada vez más largas? ¿La duración tiene algo que ver con el rating?
3. ¿Cuántos votos hacen falta para que un rating sea confiable?

**[Ver el dashboard en Power BI](https://app.powerbi.com/view?r=eyJrIjoiMjEwMWJmZGItZWFhYy00YmZkLWJlYmYtZTQxNmZjODU1YTc4IiwidCI6ImI3MjgxM2FiLTZmYmYtNDg0ZS05MWVhLWE5OTE1YWUzZTRiMiIsImMiOjR9)** (5 páginas, público)

**Stack:** Airflow 3 · Databricks (AWS, Unity Catalog, Delta) · SQL · PySpark · Power BI

---

## Arquitectura

```mermaid
flowchart LR
    A[datasets.imdbws.com<br/>4 archivos .tsv.gz] --> B[Airflow<br/>DAG upload_to_databricks]
    B -->|databricks-sdk| C[Volume<br/>/Volumes/imdb/landing/raw]
    B -->|jobs.run_now| J[Job imdb<br/>serverless]
    J --> D[bronze<br/>todo STRING]
    C --> D
    D --> E[silver<br/>tipos y nulos]
    E --> F[gold<br/>modelo estrella]
    F --> G[semantic<br/>vistas]
    G --> H[Power BI]
```

### Ingesta (Airflow)

El DAG `upload_to_databricks` (en `dags/imdb.py`) hace esto:

- Sube cada `.tsv.gz` al volume `/Volumes/imdb/landing/raw/` con `databricks-sdk`. Una tarea por archivo, así si falla uno se reintenta solo ese (`retries=3`).
- Antes de subir compara el hash SHA-256 del archivo con el `.sha256` que quedó guardado al lado en la subida anterior. Si no cambió, no lo vuelve a subir.
- Si ningún archivo cambió, corta ahí (`short_circuit`) y no dispara nada.
- Si algo cambió, dispara el Job de Databricks con `w.jobs.run_now(...)` y espera a que termine.

Por ahora el DAG se corre a mano (`schedule=None`).

### Transformación (Databricks)

Todo vive en el catálogo `imdb` de Unity Catalog, con un schema por capa. El Job `imdb` corre las tres capas en orden en cómputo serverless: `bronze_ETL → silver_ETL → gold_ETL`.

| Capa | Qué hace |
|---|---|
| **bronze** | Lee los archivos con `read_files` (CSV separado por tab) y los guarda tal cual, todo como `STRING`. Carga con `INSERT OVERWRITE`, así que se puede correr varias veces y el resultado es el mismo. |
| **silver** | Convierte `\N` a `NULL` y aplica los tipos finales (años, votos y duración a `INT`, rating a `DECIMAL(3,1)`, `isAdult` a `BOOLEAN`). Quedan afuera 29 filas de `title_basics` mal parseadas: el título empieza con comillas y un tab corre las columnas. Preferí excluirlas antes que inventar datos para "arreglarlas". |
| **gold** | Modelo estrella: `fact_title_rating` (rating, votos, duración), `dim_title` (solo `movie` y `tvMovie`, con columna `decade`), `dim_person` y `bridge_title_person`, que resuelve la relación muchos a muchos entre títulos y personas (director, actor, guionista, etc.). |
| **semantic** | Vistas que alimentan el dashboard: `v_rating_por_votos`, `v_duracion_por_decada`, `v_duracion_vs_rating`, `v_ranking_directores` y `v_directores_por_decada`. |

Cada capa tiene su notebook de checks de carga (conteos contra la capa anterior, nulos y grano).

---

## Qué encontré

- **Votos y confiabilidad.** Los títulos con menos de 10 votos tienen un rating promedio de 6,66, más alto que el de cualquier tramo con más votos (el piso es 5,79, en el tramo de 100 a 999). Con pocos votos el rating lo inflan los amigos y la familia. Desde unos 1.000 votos el rating se estabiliza, y ese es el mínimo que uso en el resto del análisis.
- **Duración.** La mediana pasa de 60 a 90 minutos entre los comienzos del cine y 1950. Después queda plana, entre 90 y 93 minutos. Las películas no se están alargando.
- **Duración y rating.** La correlación es de 0,251: positiva pero débil.
- **Promedio simple vs. ponderado.** Coppola tiene 6,66 de promedio simple y 8,55 ponderado por votos. Sus películas más vistas son las mejor puntuadas, y el promedio simple las pesa igual que a las que casi nadie votó. Por eso el ranking de directores muestra los dos.

### Calidad de datos

- 880 `nconst` (0,03%) aparecen en `title_principals` pero no tienen fila en `name_basics`. Son IDs altos de títulos recientes, así que parece un desfase entre la fecha de generación de los archivos y no un error de la carga.
- 22 películas no tienen año.
- Hay dos directores distintos llamados George Miller. Por eso todo se agrupa por `nconst` y no por nombre.

---

## Estado

**Hecho**

- [x] Ingesta con Airflow: subida idempotente por hash, reintentos por archivo y disparo del Job
- [x] Bronze, silver y gold con checks de carga
- [x] Capa semántica con las vistas del análisis
- [x] Dashboard de 5 páginas publicado en Power BI

**Próximo**

- [ ] Cargas incrementales diarias con `MERGE` en lugar de recargar todo
- [ ] Carpetas por fecha en el landing
- [ ] Schedule diario en Airflow
- [ ] Optimizar bronze: hoy no tiene clustering y lee `.gz`, que Spark no puede dividir entre workers
- [ ] Manejo de cambios de esquema en los archivos de origen

---

## Estructura del repo

```
dags/
  imdb.py                     DAG de Airflow (subida al landing + disparo del Job)
bronze/
  00 - inspeccion_landing     revisión de los archivos en el volume
  01 - DDL                    tablas, todo STRING
  02 - ETL                    carga desde landing con read_files
  03 - checks_de_carga        grano, nulos y \N
  04 - EDA                    exploración
  05 - Hallazgos              conclusiones de la exploración
silver/
  00 - DDL                    tablas con tipos finales
  01 - ETL                    carga desde bronze, \N a NULL
  02 - check_de_carga         filas, nulos y grano
gold/
  00 - DDL                    modelo estrella
  01 - ETL                    carga desde silver
  02 - checks_de_carga
semantic/
  metricas                    vistas para el dashboard
```

---

## Cómo correrlo

Necesitás un workspace de Databricks con Unity Catalog y una instancia de Airflow 3.

1. Descargá los cuatro archivos de [datasets.imdbws.com](https://datasets.imdbws.com/): `name.basics`, `title.basics`, `title.principals` y `title.ratings` (`.tsv.gz`).
2. En Databricks, creá el catálogo `imdb`, los schemas `landing`, `bronze`, `silver`, `gold` y `semantic`, y el volume `imdb.landing.raw`.
3. Importá los notebooks y corré los `DDL` de cada capa una vez.
4. Creá un Job con tres tareas en orden: `bronze/02 - ETL` → `silver/01 - ETL` → `gold/01 - ETL`.
5. En Airflow, instalá `databricks-sdk` y definí las variables de entorno `DATABRICKS_HOST` y `DATABRICKS_TOKEN`.
6. Ajustá en `dags/imdb.py` la carpeta de origen de los archivos y el ID del Job, y disparalo a mano desde la UI de Airflow.
7. Corré `semantic/metricas` para crear las vistas y conectá Power BI al SQL warehouse.

---

## English summary

End-to-end pipeline on IMDb's public datasets (~134M rows): Airflow uploads the files to a Databricks volume (SHA-256 change detection, per-file retries) and triggers a serverless Job that builds bronze, silver and a gold star schema in Unity Catalog. A semantic layer of SQL views feeds a [published Power BI dashboard](https://app.powerbi.com/view?r=eyJrIjoiMjEwMWJmZGItZWFhYy00YmZkLWJlYmYtZTQxNmZjODU1YTc4IiwidCI6ImI3MjgxM2FiLTZmYmYtNDg0ZS05MWVhLWE5OTE1YWUzZTRiMiIsImMiOjR9). Next steps: daily incremental loads with `MERGE`, scheduling and schema-change handling.

---

## Datos y licencia

Information courtesy of IMDb (https://www.imdb.com). Used with permission.

Los datos se usan para un proyecto personal sin fines comerciales, según las [condiciones de IMDb](https://developer.imdb.com/non-commercial-datasets/). Los archivos no se incluyen en este repo.
