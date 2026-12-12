import json
import os
import re
import sys
import time

import requests
from bs4 import BeautifulSoup

TOP_URL = "https://www.gutenberg.org/browse/scores/top"
CARPETA_LIBROS = "libros"
HEADERS = {"User-Agent": "Mozilla/5.0 (proyecto academico - materia SD)"}


def obtener_top_100():
    resp = requests.get(TOP_URL, headers=HEADERS, timeout=15)
    resp.raise_for_status()
    soup = BeautifulSoup(resp.text, "html.parser")

    libros, vistos = [], set()
    for enlace in soup.find_all("a", href=re.compile(r"^/ebooks/\d+$")):
        ebook_id = enlace["href"].split("/")[-1]
        if ebook_id in vistos:
            continue
        vistos.add(ebook_id)
        titulo = re.sub(r"\s*\(\d+\)\s*$", "", enlace.get_text(strip=True))
        libros.append((ebook_id, titulo))
        if len(libros) == 100:
            break
    return libros


def descargar_txt(ebook_id, ruta):
    urls = [
        f"https://www.gutenberg.org/cache/epub/{ebook_id}/pg{ebook_id}.txt",
        f"https://www.gutenberg.org/ebooks/{ebook_id}.txt.utf-8",
        f"https://www.gutenberg.org/files/{ebook_id}/{ebook_id}-0.txt",
    ]
    for url in urls:
        try:
            resp = requests.get(url, headers=HEADERS, timeout=30)
        except requests.RequestException:
            continue
        if resp.status_code == 200 and resp.content:
            with open(ruta, "wb") as f:
                f.write(resp.content)
            return True
    return False


def cargar_catalogo(carpeta):
    ruta = os.path.join(carpeta, "catalogo.json")
    if os.path.exists(ruta):
        with open(ruta, encoding="utf-8") as f:
            return json.load(f)
    return {}


def guardar_catalogo(carpeta, catalogo):
    with open(os.path.join(carpeta, "catalogo.json"), "w", encoding="utf-8") as f:
        json.dump(catalogo, f, ensure_ascii=False, indent=2)


def descargar_libros(n, carpeta=CARPETA_LIBROS):
    if not 1 <= n <= 100:
        raise ValueError("n debe estar entre 1 y 100")
    os.makedirs(carpeta, exist_ok=True)

    catalogo = cargar_catalogo(carpeta)
    resultado = {"descargados": [], "ya_existian": [], "sin_txt": []}
    contados = 0

    for ebook_id, titulo in obtener_top_100():
        if contados == n:
            break
        ruta = os.path.join(carpeta, f"{ebook_id}.txt")
        if os.path.exists(ruta):
            resultado["ya_existian"].append((ebook_id, titulo))
            contados += 1
        elif descargar_txt(ebook_id, ruta):
            resultado["descargados"].append((ebook_id, titulo))
            contados += 1
            time.sleep(1)                    
        else:
            resultado["sin_txt"].append((ebook_id, titulo))
            continue                          
        catalogo[ebook_id] = titulo

    guardar_catalogo(carpeta, catalogo)
    return resultado


if __name__ == "__main__":
    n = int(sys.argv[1]) if len(sys.argv) > 1 else 5
    print(f"Descargando los primeros {n} libros .txt del top 100...")
    r = descargar_libros(n)
    for clave, libros in r.items():
        print(f"\n{clave}: {len(libros)}")
        for ebook_id, titulo in libros:
            print(f"  {ebook_id}: {titulo}")
