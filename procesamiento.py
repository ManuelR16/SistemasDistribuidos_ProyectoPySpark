import json
import os
import string
import sys
import threading
import time

import numpy as np
from pyspark.ml.feature import CountVectorizer, IDF, Normalizer, RegexTokenizer, StopWordsRemover
from pyspark.sql import SparkSession
from pyspark.sql import functions as F

from descarga import cargar_catalogo

CARPETA_LIBROS = "libros"
CARPETA_DATOS = "datos"
MEMORIA_DRIVER = "3g"          

_candado = threading.Lock()    


def cargar_stopwords():
    from nltk.corpus import stopwords
    try:
        return stopwords.words("english")
    except LookupError:
        import nltk
        nltk.download("stopwords", quiet=True)
        return stopwords.words("english")


def crear_spark():
    os.environ["PYSPARK_PYTHON"] = sys.executable   
    spark = (
        SparkSession.builder
        .master("local[*]")
        .appName("similitudes-libros")
        .config("spark.driver.memory", MEMORIA_DRIVER)
        .config("spark.sql.shuffle.partitions", "8")   
        .config("spark.ui.showConsoleProgress", "false")
        .getOrCreate()
    )
    spark.sparkContext.setLogLevel("ERROR")
    return spark


def leer_libros(spark, carpeta):
    patron = os.path.join(os.path.abspath(carpeta), "*.txt")
    pares = spark.sparkContext.wholeTextFiles(patron)         
    filas = pares.map(lambda p: (os.path.basename(p[0])[:-4], p[1]))
    return spark.createDataFrame(filas, ["id", "texto"]).repartition(8)


def construir_vectores(df, stopwords):
    df = df.withColumn("texto", F.translate("texto", string.punctuation, ""))
    # Minúsculas y separación por espacios en blanco.
    df = RegexTokenizer(inputCol="texto", outputCol="palabras",
                        pattern=r"\s+", toLowercase=True).transform(df)
    df = StopWordsRemover(inputCol="palabras", outputCol="relevantes",
                          stopWords=stopwords).transform(df).select("id", "relevantes")

    modelo_cv = CountVectorizer(inputCol="relevantes", outputCol="tf").fit(df)
    df = modelo_cv.transform(df)
    df = IDF(inputCol="tf", outputCol="tfidf").fit(df).transform(df)
    df = Normalizer(inputCol="tfidf", outputCol="norm", p=2.0).transform(df)
    return df.select("id", "tfidf", "norm"), modelo_cv.vocabulary


def calcular_similitudes(spark, df_vectores):
    filas = sorted(df_vectores.select("id", "norm").collect(), key=lambda r: int(r["id"]))
    ids = [r["id"] for r in filas]
    vectores = [(r["norm"].indices, r["norm"].values) for r in filas]
    difusion = spark.sparkContext.broadcast(vectores)

    def fila_de_similitudes(i):
        idx_a, val_a = difusion.value[i]
        fila = []
        for idx_b, val_b in difusion.value:
            _, pos_a, pos_b = np.intersect1d(idx_a, idx_b, assume_unique=True, return_indices=True)
            fila.append(float(np.dot(val_a[pos_a], val_b[pos_b])))
        return i, fila

    n = len(ids)
    resultado = spark.sparkContext.parallelize(range(n), 8).map(fila_de_similitudes).collect()
    matriz = [None] * n
    for i, fila in resultado:
        matriz[i] = [round(v, 6) for v in fila]
    difusion.unpersist()
    return ids, matriz


def _escribir_json(ruta, objeto):
    with open(ruta + ".tmp", "w", encoding="utf-8") as f:
        json.dump(objeto, f, ensure_ascii=False, separators=(",", ":"))
    os.replace(ruta + ".tmp", ruta)


def calcular_matriz(carpeta_libros=CARPETA_LIBROS, carpeta_datos=CARPETA_DATOS):
    hay_carpeta = os.path.isdir(carpeta_libros)
    n_archivos = len([f for f in os.listdir(carpeta_libros) if f.endswith(".txt")]) if hay_carpeta else 0
    if n_archivos < 2:
        raise ValueError("Necesitas al menos 2 libros descargados para calcular similitudes.")

    inicio = time.time()
    with _candado:
        spark = crear_spark()
        try:
            df = leer_libros(spark, carpeta_libros)
            df_vectores, vocabulario = construir_vectores(df, cargar_stopwords())
            df_vectores.cache()
            df_vectores.count()                              # materializa el caché
            ids, matriz = calcular_similitudes(spark, df_vectores)
            vectores = {r["id"]: r["tfidf"] for r in df_vectores.select("id", "tfidf").collect()}
        finally:
            spark.stop()

    catalogo = cargar_catalogo(carpeta_libros)
    libros = {}
    for id_ in ids:
        v = vectores[id_]
        pares = [(int(i), round(float(w), 6)) for i, w in zip(v.indices, v.values) if w > 0]
        libros[id_] = {
            "titulo": catalogo.get(id_, id_),
            "indices": [i for i, _ in pares],
            "pesos": [w for _, w in pares],
        }

    os.makedirs(carpeta_datos, exist_ok=True)
    _escribir_json(os.path.join(carpeta_datos, "vectores.json"),
                   {"vocabulario": vocabulario, "libros": libros})
    _escribir_json(os.path.join(carpeta_datos, "matriz_similitudes.json"),
                   {"ids": ids, "titulos": [libros[i]["titulo"] for i in ids], "matriz": matriz})

    return {
        "n_libros": len(ids),
        "tam_vocabulario": len(vocabulario),
        "segundos": round(time.time() - inicio, 1),
    }


if __name__ == "__main__":
    r = calcular_matriz()
    print(f"\nLibros procesados:      {r['n_libros']}")
    print(f"Palabras distintas:     {r['tam_vocabulario']}")
    print(f"Tiempo:                 {r['segundos']} s")
    print(f"Archivos guardados en:  {CARPETA_DATOS}/\n")

    with open(os.path.join(CARPETA_DATOS, "vectores.json"), encoding="utf-8") as f:
        datos = json.load(f)
    vocab = datos["vocabulario"]
    for libro in datos["libros"].values():
        pares = sorted(zip(libro["pesos"], libro["indices"]), reverse=True)[:6]
        print(f"{libro['titulo'][:42]:<42} " + ", ".join(vocab[i] for _, i in pares))
