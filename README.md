## English summary

End-to-end pipeline on IMDb's public datasets (4 files, ~134 million rows) to answer: which directors have the best ratings (with minimum films and votes), are movies getting longer, and how many votes make a rating reliable?

- Airflow DAG uploads each file to Databricks, one task per file so only the failed one is retried.
- Bronze: raw data as it arrived, with grain and null checks.
- Silver: final data types, `\N` normalized to NULL. 29 corrupted rows were dropped instead of "fixed" by inventing data.
- Next: gold layer, interactive dashboard and incremental loads.

**Stack:** Airflow · Databricks · SQL · PySpark

**Status:** in progress (bronze and silver done)

*The full project log below is in Spanish.*

---

```md
# Proyecto IMDb - Barabas Cristian

## Resumen

Proyecto pipeline-end-to-end sobre datos de la plataforma de peliculas IMDb (4 archivos con unas 134 millones de filas.). Las preguntas que se buscan responder son las siguientes:

- ¿Qué directores tienen el mejor rating promedio, con un mínimo de películas y votos?
- ¿Las películas son cada vez más largas? ¿La duración se relaciona con el rating?
- ¿Cuántos votos hacen falta para que un rating sea confiable?

Datos de IMDb (https://datasets.imdbws.com/). Licencia no comercial: no se redistribuyen los archivos.

## Plan

### Cómo va a funcionar
Paso 1: Airflow orquesta todo, sube los archivos al landing en Databricks y, solo si todas las subidas salieron bien, dispara el Job de transformación.
Paso 2: Luego Databricks transforma los datos utilizando arquitectura Medallion (bronze, silver, gold), usando principalmente SQL, y Python/PySpark de ser necesario. Se utilizaran Slowly Changing Dimensions (Tipo 1, 2 y 3 de ser necesario).
Paso 3: Dashboard interactivo para filtrar por género, director, década, etc.
Paso 4: Primero una carga batch completa; después, cargas incrementales detectando qué cambió entre descargas.
Paso 5: Al final, un pipeline que va a ser idempotente, automatizado y estará optimizado de la mejor manera posible dentro de las posibilidades.

## Dia 1, Lunes 7/12/2026:
  Se concluyo exitosamente la carga de archivos a la capa landing de Databricks "/Volumes/imdb/landing/raw". La carga paso por un DAG de Airflow, donde subió los 4 archivos antes mencionados.
Para poder hacer la carga, se conecto Databricks a Airflow a traves de variables del entorno(DATABRICKS_HOST y DATABRICKS_TOKEN).
La idea es simular una carga desde un servidor externo al que esta plataforma no tiene acceso(de momento los archivos solo estan en local) (Para interesados el codigo de Airflow esta en la carpeta dags/).

Luego se procedio a la creacion de los schemas (bronze, silver y gold). Y posteriormente comenze el DDL de bronze, donde primero tuve que verificar como vinieron los archivos. Esto lo hice de 2 maneras:

- Por Ubuntu, usando zcat archivo.tsv.gz | head -5, para ver las primeras 5 filas.
- Por Databricks, usando:

read_files('path',
format => 'CSV', sep => '\t',
header => true,
inferColumnTypes => false)


Una vez concluida la inspección, se procedió a la creacion de las Tablas name_basics, title_basics, title_principals, title_ratings y por supuesto, la carga de las mismas(ETL). Se inspecciono los datos de landing y bronze, los datos de las cargas coincidieron en todas las tablas demostrando así una carga exitosa.

Por ultimo, se comenzó el análisis EDA sobre la capa bronze, y se creo el notebook de Hallazgos.

## Notebooks en este orden:

### Bronze

0. `inspeccion_landing`: mirar los archivos del volume.
1. `DDL`: crear las tablas, todo en string.
2. `ETL`: cargar desde landing con `read_files`.
3. `checks_de_carga`: grano, nulos y `\N`.
4. `EDA`: explorar.
5. `Hallazgos`: resultados de la exploracion.

## Dia 2, Miercoles 9/12/2026:
Se termino el EDA de bronze y se cargo silver de las 4 tablas.

En silver, `\N` pasa a NULL. Los años, los votos, el runtime y el ordering quedan en INT. averageRating queda en DECIMAL(3,1). isAdult queda en BOOLEAN.

En title_basics se dejaron afuera 29 filas: el titulo arranca con comillas y un tab corre las columnas, asi que isAdult trae un año. No se arreglaron.

El grano quedo asi: title_basics y title_ratings por tconst, name_basics por nconst, title_principals por tconst + ordering.

## Notebooks en este orden:

### Silver

0. `DDL`: crear las tablas con los tipos finales.
1. `ETL`: cargar desde bronze, `\N` a NULL.
2. `checks_de_carga`: filas, nulos y grano.

```
