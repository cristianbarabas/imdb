from datetime import timedelta

from airflow.sdk import dag, task
from databricks.sdk import WorkspaceClient

import hashlib, io

origen = "/home/crist/projects/airflow-databricks/source/"
destino = "/Volumes/imdb/landing/raw/"
archivos = ["title.ratings.tsv.gz", "title.principals.tsv.gz", "title.basics.tsv.gz", "name.basics.tsv.gz"]

@dag(schedule=None)
def upload_to_databricks():

    @task(retries=3, retry_delay=timedelta(minutes=2))
    def subir(archivo):
        w = WorkspaceClient()
        local = origen + archivo
        remoto = destino + archivo
        marca = remoto + ".sha256"   # archivito con la huella de la última subida

        # Huella del archivo local (se lee en bloques para no llenar la memoria)
        h = hashlib.sha256()
        with open(local, "rb") as f:
            for bloque in iter(lambda: f.read(8 * 1024 * 1024), b""):
                h.update(bloque)
        huella = h.hexdigest()

        # Si la huella guardada es igual, el contenido no cambió: no sube
        try:
            if w.files.download(marca).contents.read().decode() == huella:
                return False
        except Exception:
            pass  # primera vez: no hay marca todavía

        with open(local, "rb") as f:
            w.files.upload(remoto, f, overwrite=True)
        w.files.upload(marca, io.BytesIO(huella.encode()), overwrite=True)
        return True

    @task.short_circuit
    def hubo_cambios(resultados):
        return any(resultados)

    @task
    def correr_job():
        w = WorkspaceClient()
        w.jobs.run_now(job_id=319494619650675).result()

    subidas = subir.expand(archivo=archivos)
    hubo_cambios(subidas) >> correr_job()

upload_to_databricks()
