import requests
from flask import Flask, render_template, request

from consultas import (cargar_matriz, describir_libro, libros_disponibles, recomendar_libros, vista_matriz)
from descarga import CARPETA_LIBROS, cargar_catalogo, descargar_libros
from procesamiento import calcular_matriz

app = Flask(__name__)


def contexto_base():
    datos = cargar_matriz()
    libros = libros_disponibles()
    return {
        "total_libros": len(cargar_catalogo(CARPETA_LIBROS)),
        "matriz": vista_matriz(datos) if datos else None,
        "libros": libros,
        "hay_calculados": any(l["listo"] for l in libros),
        "max_recomendaciones": max(len(datos["ids"]) - 1, 1) if datos else 1,
    }


@app.route("/")
def inicio():
    return render_template("index.html", n_valor=5, **contexto_base())


@app.route("/descargar", methods=["POST"])
def descargar():
    texto = request.form.get("n", "").strip()
    resultado, error = None, None
    try:
        resultado = descargar_libros(int(texto))
    except ValueError:
        error = "Escribe un número entero entre 1 y 100."
    except requests.RequestException:
        error = "No se pudo conectar con Project Gutenberg. Revisa tu internet e inténtalo de nuevo."
    return render_template(
        "index.html",
        n_valor=texto or 5,
        resultado=resultado,
        error_descarga=error,
        **contexto_base(),
    )


@app.route("/calcular", methods=["POST"])
def calcular():
    resumen, error = None, None
    try:
        resumen = calcular_matriz()
    except ValueError as e:                      
        error = str(e)
    except Exception:
        app.logger.exception("Falló el cálculo con Spark")
        error = "Ocurrió un error al calcular con Spark. Revisa la terminal para ver el detalle."
    return render_template(
        "index.html",
        n_valor=5,
        resumen=resumen,
        error_calculo=error,
        recien=resumen is not None,
        **contexto_base(),
    )


@app.route("/describir", methods=["POST"])
def describir():
    id_libro = request.form.get("libro", "")
    texto_n = request.form.get("n_palabras", "").strip()
    descripcion, error = None, None
    try:
        n = int(texto_n)
    except ValueError:
        error = "Escribe un número entero entre 1 y 100."
    else:
        try:
            descripcion = describir_libro(id_libro, n)
        except ValueError as e:
            error = str(e)
    return render_template(
        "index.html",
        n_valor=5,
        libro_sel=id_libro,
        n_palabras=texto_n or 10,
        descripcion=descripcion,
        error_descripcion=error,
        **contexto_base(),
    )


@app.route("/recomendar", methods=["POST"])
def recomendar():
    id_libro = request.form.get("libro_gusta", "")
    texto_n = request.form.get("n_recomendaciones", "").strip()
    recomendacion, error = None, None
    try:
        n = int(texto_n)
    except ValueError:
        error = "Escribe un número entero."
    else:
        try:
            recomendacion = recomendar_libros(id_libro, n)
        except ValueError as e:
            error = str(e)
    return render_template(
        "index.html",
        n_valor=5,
        libro_gusta=id_libro,
        n_recomendaciones=texto_n or 3,
        recomendacion=recomendacion,
        error_recomendacion=error,
        **contexto_base(),
    )


if __name__ == "__main__":
    app.run(debug=True)
