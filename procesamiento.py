import json
import math
import os
import string
import sys
import threading
import time

from pyspark.sql import SparkSession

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
        .appName("similitudes-mapreduce")
        .config("spark.driver.memory", MEMORIA_DRIVER)
        .config("spark.ui.enabled", "false")       
        .getOrCreate()
    )
    spark.sparkContext.setLogLevel("ERROR")
    return spark


def leer_libros(sc, carpeta):
    patron = os.path.join(os.path.abspath(carpeta), "*.txt")
    return (sc.wholeTextFiles(patron, minPartitions=8)
              .map(lambda par: (os.path.basename(par[0])[:-4], par[1])))


def etapa_1_tf(libros, stopwords_bc):
    tabla = str.maketrans("", "", string.punctuation)    

    def mapear(par):
        id_libro, texto = par
        parados = stopwords_bc.value
        for palabra in texto.lower().translate(tabla).split():
            if palabra not in parados:
                yield (id_libro, palabra), 1

    return libros.flatMap(mapear).reduceByKey(lambda a, b: a + b)


def etapa_2_df(tf):
    return tf.map(lambda kv: (kv[0][1], 1)).reduceByKey(lambda a, b: a + b)


def etapa_3_pesos(tf, df, n_libros):
    por_palabra = tf.map(lambda kv: (kv[0][1], (kv[0][0], kv[1])))    

    def calcular(par):
        palabra, ((id_libro, tf_valor), df_valor) = par
        return (id_libro, palabra), tf_valor * math.log((n_libros + 1) / (df_valor + 1))

    return por_palabra.join(df).map(calcular).filter(lambda kv: kv[1] > 0)


def etapa_4_normalizar(pesos):
    normas = (pesos.map(lambda kv: (kv[0][0], kv[1] ** 2))
                    .reduceByKey(lambda a, b: a + b)
                    .mapValues(math.sqrt))

    por_libro = pesos.map(lambda kv: (kv[0][0], (kv[0][1], kv[1])))    

    def dividir(par):
        id_libro, ((palabra, peso), norma) = par
        return palabra, (id_libro, peso / norma)

    return por_libro.join(normas).map(dividir)


def etapa_5_similitudes(normalizados):
    def pares(kv):
        palabra, libros = kv
        libros = sorted(libros)
        for i in range(len(libros)):
            for j in range(i, len(libros)):
                yield (libros[i][0], libros[j][0]), libros[i][1] * libros[j][1]

    return normalizados.groupByKey().flatMap(pares).reduceByKey(lambda a, b: a + b)


def _escribir_json(ruta, objeto):
    with open(ruta + ".tmp", "w", encoding="utf-8") as f:
        json.dump(objeto, f, ensure_ascii=False, separators=(",", ":"))
    os.replace(ruta + ".tmp", ruta)


def calcular_matriz(carpeta_libros=CARPETA_LIBROS, carpeta_datos=CARPETA_DATOS):
    if os.path.isdir(carpeta_libros):
        ids = sorted((f[:-4] for f in os.listdir(carpeta_libros) if f.endswith(".txt")), key=int)
    else:
        ids = []
    if len(ids) < 2:
        raise ValueError("Necesitas al menos 2 libros descargados para calcular similitudes.")

    inicio = time.time()
    with _candado:
        spark = crear_spark()
        sc = spark.sparkContext
        stopwords_bc = sc.broadcast(frozenset(cargar_stopwords()))
        en_cache = []
        try:
            libros = leer_libros(sc, carpeta_libros)

            tf = etapa_1_tf(libros, stopwords_bc).cache()
            en_cache.append(tf)
            df = etapa_2_df(tf)
            vocabulario = sorted(df.keys().collect())

            pesos = etapa_3_pesos(tf, df, len(ids)).cache()
            en_cache.append(pesos)
            normalizados = etapa_4_normalizar(pesos).cache()
            en_cache.append(normalizados)

            similitudes = etapa_5_similitudes(normalizados).collect()
            lista_pesos = pesos.collect()
        finally:
            for rdd in en_cache:
                rdd.unpersist()
            stopwords_bc.unpersist()

    n = len(ids)
    posicion = {id_: i for i, id_ in enumerate(ids)}
    matriz = [[0.0] * n for _ in range(n)]
    for (a, b), valor in similitudes:
        matriz[posicion[a]][posicion[b]] = matriz[posicion[b]][posicion[a]] = round(valor, 6)

    indice = {palabra: i for i, palabra in enumerate(vocabulario)}
    catalogo = cargar_catalogo(carpeta_libros)
    libros_json = {id_: {"titulo": catalogo.get(id_, id_), "indices": [], "pesos": []} for id_ in ids}
    for (id_libro, palabra), peso in sorted(lista_pesos, key=lambda p: indice[p[0][1]]):
        libros_json[id_libro]["indices"].append(indice[palabra])
        libros_json[id_libro]["pesos"].append(round(peso, 6))

    os.makedirs(carpeta_datos, exist_ok=True)
    _escribir_json(os.path.join(carpeta_datos, "vectores.json"),
                   {"vocabulario": vocabulario, "libros": libros_json})
    _escribir_json(os.path.join(carpeta_datos, "matriz_similitudes.json"),
                   {"ids": ids, "titulos": [libros_json[i]["titulo"] for i in ids], "matriz": matriz})

    return {
        "n_libros": n,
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
