# TP3 – Spark Streaming: Monitoreo de tráfico

Trabajo Práctico 3 de **Conceptos y aplicaciones en Big Data** (modalidad presencial).
Implementación en **PySpark Streaming** (DStreams) de tres consultas que se actualizan constantemente a medida que llegan nuevos datos de geoposición de los vehículos de la ciudad de Zootopia.

**Autor:** Franco Cazalá

## Datos de entrada

Los datos llegan como archivos de texto que van apareciendo en una carpeta. Cada línea es un registro con los campos separados por tabulador:

```
ID_Vehiculo    Latitud    Longitud    Timestamp    Destino
```

- Un **viaje** es una serie de coordenadas que termina en un registro con **destino** (por ejemplo `Cine`, `Museo`, `Plaza`).
- Los registros con el campo `Destino` vacío son geolocalizaciones del trayecto (el vehículo está en movimiento).

En `datos_stream/` hay 10 archivos de ejemplo (`stream1.csv` a `stream10.csv`, de unas 950 líneas cada uno) para simular el flujo de datos. Aunque tengan extensión `.csv`, los campos están separados por tabulador, no por coma.

## Estructura del repositorio

```
.
├── punto1.py          # Viajes por vehículo (acumulado)
├── punto2.py          # Top 3 de tipos de destino más visitados
├── punto3.py          # Vehículos en movimiento por franja horaria
├── datos_stream/      # Archivos de ejemplo para simular el flujo
│   ├── stream1.csv
│   └── ... stream10.csv
├── .gitignore
└── README.md
```

## Requisitos

- Python 3.8 o superior
- Java (JDK 8, 11 o 17) instalado, lo necesita Spark
- PySpark:

```bash
pip install pyspark
```

Los scripts usan la API de DStreams. PySpark muestra un aviso diciendo que está deprecada ("DStream is deprecated"): es normal y no afecta el funcionamiento.

## Cómo ejecutar

Los scripts vigilan la carpeta `entrada_stream/` y procesan **solo los archivos que aparecen después de que arrancan**. Por eso hay que usar dos terminales, siempre desde la raíz del repositorio.

**1. Creá la carpeta vacía que van a vigilar los scripts:**

```bash
mkdir entrada_stream
```

**2. En la terminal 1, arrancá el script que quieras probar** (por ejemplo el punto 1):

```bash
python punto1.py
```

Esperá a que empiece a imprimir los bloques `Time: ...` (uno cada 10 segundos).

**3. En la terminal 2, copiá los archivos de a uno, con una pausa entre cada uno:**

```bash
for i in 1 2 3 4 5 6 7 8 9 10; do cp datos_stream/stream$i.csv entrada_stream/; sleep 10; done
```

En Windows se pueden copiar a mano, uno por vez, desde el explorador de archivos.

**4. Para frenar el script**, apretá `Ctrl + C` en la terminal 1.

Cada script crea una carpeta de checkpoint (`buffer_punto1`, `buffer_punto2`, `buffer_punto3`) y la borra al arrancar para no mezclar ejecuciones anteriores.

## Configuración común

- `SparkContext("local[2]", ...)`: 2 hilos, uno recibe datos y otro los procesa.
- `StreamingContext(sc, 10)`: se procesa un lote cada **10 segundos**.
- `checkpoint`: necesario para `updateStateByKey`, que guarda el estado entre lotes.
- `fUpdate(newValues, history)`: suma los valores nuevos del lote al total acumulado de esa clave.

## Descripción de cada punto

### Punto 1 – Viajes por vehículo

Se queda con los registros que tienen destino (cada uno marca el fin de un viaje), arma pares `(ID_Vehiculo, 1)` y los suma con `reduceByKey` dentro de cada lote. Luego `updateStateByKey` acumula ese conteo con el histórico, así el total se va actualizando con cada lote nuevo.

- Salida por consola: `(ID_Vehiculo, cantidad de viajes acumulada)`

### Punto 2 – Top 3 de destinos

Filtra los registros con destino, descarta el tipo `Otro`, cuenta visitas por tipo de destino y las acumula con `updateStateByKey`. Después invierte los pares a `(cantidad, destino)`, ordena de mayor a menor con `transform` y `sortByKey(False)`, vuelve a `(destino, cantidad)` e imprime solo los 3 primeros con `pprint(3)`.

Ejemplo de salida:

```
('Cine', 9)
('Museo', 3)
('Plaza', 3)
```

### Punto 3 – Vehículos en movimiento por franja horaria

Un vehículo está en movimiento en una franja si registra al menos una geolocalización (registro sin destino) dentro de ella. La duración de la franja es fija y está al principio del script, enviada a los workers como **variable broadcast**:

```python
duracion_franja = 300
```

Pasos: se calcula la franja de cada registro (`timestamp // duración`), se arma la clave `(franja, vehículo)`, se acumula con `updateStateByKey` para recordar qué vehículos ya aparecieron en cada franja (sin contarlos dos veces) y finalmente se cuentan las claves por franja.

Ejemplo de salida:

```
('0-300', 20)
('300-600', 20)
('600-900', 20)
('900-1200', 20)
```

## Conceptos de Spark Streaming utilizados

`StreamingContext`, `textFileStream`, `map`, `filter`, `reduceByKey`, `updateStateByKey`, `transform`, `checkpoint`, `pprint` y variables `broadcast`.
