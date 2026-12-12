--Biblioteca Gutenberg con PySpark

Aplicación web (Flask) que descarga libros del Proyecto Gutenberg, calcula con **PySpark** los vectores de pesos TF-IDF y la matriz de similitudes entre ellos, y permite describir un libro por sus palabras más representativas y recomendar libros parecidos.

Proyecto de la materia de Sistemas Distribuidos, Facultad de Informática Culiacán.
Nombre: Manuel Enrique Rios Baez.

--Funciones
| Botón | Qué hace |
| 1. Descargar libros | Descarga los primeros *n* libros `.txt` del top 100 de Gutenberg (solo Python y BeautifulSoup) |
| 2. Calcular matriz de similitudes | Con PySpark calcula los vectores de pesos y la matriz de similitudes, y los guarda en `datos/` |
| 3. Describir un libro | Muestra las *n* palabras con mayor peso TF-IDF del libro elegido |
| 4. Recomendar libros | Muestra los *n* libros más parecidos al elegido |

--Requisitos
- Python 3.10 o superior
- Java 17 o superior (Spark corre sobre la JVM)

--Instalación (Ubuntu / WSL)
```bash
git clone https://github.com/ManuelR16/SistemasDistribuidos_ProyectoPySpark
cd SistemasDistribuidos_ProyectoPySpark
sudo apt update
sudo apt install -y openjdk-17-jdk-headless python3-venv
python3 -m venv venv
source venv/bin/activate
pip install -r requirements.txt
```

--Uso
```bash
python app.py
```
Abre http://localhost:5000 
 
--Cómo se calcula
1. Se eliminan (se borran) los caracteres de `string.punctuation`.
2. Se pasa a minúsculas y se separa el texto por espacios en blanco.
3. Se eliminan las stopwords en inglés de NLTK.
4. Peso TF-IDF: conteo de cada palabra por libro (TF) por el IDF de Spark, `ln((N+1)/(df+1))`.
5. Cada vector se normaliza a longitud 1, así que la similitud coseno entre dos libros es su producto punto. Cada fila de la matriz se calcula en paralelo con PySpark, enviando los vectores a los workers con un broadcast.
6. Los vectores y la matriz se guardan en JSON dentro de `datos/`.

--Estructura
```
proyecto_pyspark/
├── app.py              
├── descarga.py         
├── procesamiento.py    
├── consultas.py        
├── templates/         
├── static/             
└── requirements.txt
```
