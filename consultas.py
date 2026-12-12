import json
import os
import time

from descarga import CARPETA_LIBROS, cargar_catalogo
from procesamiento import CARPETA_DATOS

RUTA_MATRIZ = os.path.join(CARPETA_DATOS, "matriz_similitudes.json")
RUTA_VECTORES = os.path.join(CARPETA_DATOS, "vectores.json")

_cache_vectores = {"mtime": None, "datos": None}


def cargar_matriz():
    if not os.path.exists(RUTA_MATRIZ):
        return None
    with open(RUTA_MATRIZ, encoding="utf-8") as f:
        datos = json.load(f)
    datos["calculada"] = time.strftime("%d/%m/%Y %H:%M", time.localtime(os.path.getmtime(RUTA_MATRIZ)))
    return datos


def cargar_vectores():
    if not os.path.exists(RUTA_VECTORES):
        return None
    mtime = os.path.getmtime(RUTA_VECTORES)
    if _cache_vectores["mtime"] != mtime:
        with open(RUTA_VECTORES, encoding="utf-8") as f:
            _cache_vectores["datos"] = json.load(f)
        _cache_vectores["mtime"] = mtime
    return _cache_vectores["datos"]


def libros_disponibles():
    matriz = cargar_matriz()
    calculados = set(matriz["ids"]) if matriz else set()
    libros = [{"id": i, "titulo": t, "listo": i in calculados}
              for i, t in cargar_catalogo(CARPETA_LIBROS).items()]
    return sorted(libros, key=lambda l: l["titulo"].lower())


def titulo_corto(titulo, largo=26):
    corto = titulo.rsplit(" by ", 1)[0]
    return corto if len(corto) <= largo else corto[: largo - 1] + "…"


def vista_matriz(datos):
    matriz = datos["matriz"]
    n = len(matriz)
    fuera = [matriz[i][j] for i in range(n) for j in range(n) if i != j]
    maximo = max(fuera) if fuera and max(fuera) > 0 else 1.0

    filas = []
    for i in range(n):
        celdas = []
        for j in range(n):
            valor = matriz[i][j]
            intensidad = 0.0 if i == j else min(valor / maximo, 1.0)
            celdas.append({"valor": valor, "intensidad": round(intensidad, 2), "diagonal": i == j})
        filas.append({
            "titulo": datos["titulos"][i],
            "corto": titulo_corto(datos["titulos"][i]),
            "celdas": celdas,
        })
    return {
        "n": n,
        "calculada": datos.get("calculada", ""),
        "filas": filas,
        "columnas": [f["corto"] for f in filas],
    }


def describir_libro(id_libro, n):
    if not 1 <= n <= 100:
        raise ValueError("Escribe un número entero entre 1 y 100.")
    datos = cargar_vectores()
    if datos is None:
        raise ValueError("Primero calcula la matriz (sección 2).")
    libro = datos["libros"].get(id_libro)
    if libro is None:
        raise ValueError("Ese libro todavía no está en los vectores guardados. Vuelve a calcular la matriz (sección 2).")

    vocabulario = datos["vocabulario"]
    ranking = sorted(zip(libro["pesos"], libro["indices"]), key=lambda p: (-p[0], p[1]))[:n]
    mayor = ranking[0][0] if ranking else 1.0
    palabras = [(vocabulario[i], peso, round(100 * peso / mayor)) for peso, i in ranking]
    return {"titulo": libro["titulo"], "palabras": palabras}


def recomendar_libros(id_libro, n):
    datos = cargar_matriz()
    if datos is None:
        raise ValueError("Primero calcula la matriz (sección 2).")
    ids = datos["ids"]
    if id_libro not in ids:
        raise ValueError("Ese libro todavía no está en la matriz. Vuelve a calcularla (sección 2).")
    if not 1 <= n <= len(ids) - 1:
        raise ValueError(f"Escribe un número entero entre 1 y {len(ids) - 1}.")

    posicion = ids.index(id_libro)
    fila = datos["matriz"][posicion]
    # Todos los libros menos el propio (su similitud consigo mismo es 1.0)
    candidatos = [(i, t, s) for i, t, s in zip(ids, datos["titulos"], fila) if i != id_libro]
    # Mayor similitud primero; si hay empate, orden alfabético
    candidatos.sort(key=lambda c: (-c[2], c[1].lower()))
    elegidos = candidatos[:n]

    mayor = elegidos[0][2] if elegidos and elegidos[0][2] > 0 else 1.0
    recomendados = [(i, t, s, round(100 * s / mayor)) for i, t, s in elegidos]
    return {"titulo": datos["titulos"][posicion], "recomendados": recomendados}
