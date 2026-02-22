# Instructivo de Pruebas de Escritorio — PoC MinIO + RabbitMQ

## Arquitectura de la prueba

```
[PC Local - Java 1.8]                   [Servidor 192.168.48.201]

  Generador de PDFs                       MinIO (API: :9000 / Consola: :9001)
       |                                      bucket: pdf
       v                                  RabbitMQ (AMQP: :5672 / Mgmt: :15672)
  W:\origen\                                  exchange: XPDF
       |                                      queue: QPDF
       v
  Productor --> [sube PDF a MinIO]     --> bucket "pdf"
            --> [publica JSON]         --> cola QPDF
                                              |
  Consumidor <-- [recibe JSON]         <------+
             --> [descarga de MinIO]
             --> [valida SHA-256]
             --> W:\destino\  +  data/reports/report_consumer.csv
```

### Control anti-duplicados

| Capa | Mecanismo |
|---|---|
| Productor (memoria) | `Set<String>` con nombres de archivos ya procesados |
| Productor (MinIO) | `statObject()` antes de subir: si el objeto ya existe, lo salta |
| Consumidor (memoria) | `Set<String>` con `messageId` ya procesados: detecta mensajes duplicados |

---

## Prerrequisitos en el PC local

| Requisito | Verificar con |
|---|---|
| Java 1.8 | `java -version` |
| Maven 3.x | `mvn -version` |
| Acceso a red `192.168.48.201` | `ping 192.168.48.201` |
| Unidad W: disponible | `dir W:\` |

---

## Paso 1 — Verificar servicios remotos

**MinIO (consola web):**
- URL: http://192.168.48.201:9001
- Confirmar que existe el bucket `pdf`

**RabbitMQ (consola web):**
- URL: http://192.168.48.201:15672
- Credenciales: preguntar al administrador del servidor
- Si son distintas a `guest/guest`, usar variables de entorno (ver Paso 4)

---

## Paso 2 — Compilar los proyectos

Abrir una terminal `cmd` en `d:\PROYECTOS\poc-rabbitmq`:

```cmd
cd d:\PROYECTOS\poc-rabbitmq

rem Compilar productor
cd producer
mvn clean package -DskipTests
cd ..

rem Compilar consumidor
cd consumer
mvn clean package -DskipTests
cd ..
```

Los JARs resultantes estarán en:
- `producer\target\message-producer-2.0.0.jar`
- `consumer\target\message-consumer-2.0.0.jar`

---

## Paso 3 — Crear estructura de directorios

```cmd
mkdir W:\origen
mkdir W:\destino
mkdir W:\procesados
mkdir W:\preload
mkdir data\reports
```

| Directorio | Propósito |
|---|---|
| `W:\origen` | Generador copia los PDFs aquí; el productor los toma |
| `W:\procesados` | Productor mueve los archivos aquí después de enviarlos |
| `W:\destino` | Consumidor guarda los PDFs descargados y validados |
| `W:\preload` | Generador almacena los PDFs pre-generados |
| `data\reports` | Reportes CSV del productor, consumidor y reporte final |

---

## Paso 4 — Configurar credenciales (si son distintas al default)

Si las credenciales de RabbitMQ o MinIO son diferentes a las predeterminadas,
definir variables de entorno en el CMD **antes** de ejecutar los JARs:

```cmd
rem RabbitMQ
set RABBITMQ_USER=tu_usuario
set RABBITMQ_PASSWORD=tu_password

rem MinIO (si cambiaron las credenciales del servidor)
set MINIO_ACCESS_KEY=tu_access_key
set MINIO_SECRET_KEY=tu_secret_key
```

Valores predeterminados ya configurados en el código:

| Variable | Valor predeterminado |
|---|---|
| RABBITMQ_HOST | 192.168.48.201 |
| RABBITMQ_PORT | 5672 |
| RABBITMQ_USER | guest |
| RABBITMQ_PASSWORD | guest |
| MINIO_ENDPOINT | http://192.168.48.201:9000 |
| MINIO_ACCESS_KEY | minioadmin |
| MINIO_SECRET_KEY | minioadmin |
| MINIO_BUCKET | pdf |

---

## Paso 5 — Ejecutar el Consumidor

Abrir una **primera ventana CMD** y ejecutar:

```cmd
cd d:\PROYECTOS\poc-rabbitmq
java -jar consumer\target\message-consumer-2.0.0.jar
```

Salida esperada:
```
=== MinIO + RabbitMQ PDF Consumer (Java 8) ===
Conectando a MinIO: http://192.168.48.201:9000
+ MinIO configurado
Conectando a RabbitMQ: 192.168.48.201:5672
+ RabbitMQ conectado
+ Topologia declarada: queue=QPDF
+ Prefetch=5, hilos=5
+ Reporte consumidor: data/reports/report_consumer.csv

Esperando mensajes... (Ctrl+C para salir)
```

Dejar esta ventana abierta.

---

## Paso 6 — Ejecutar el Productor

Abrir una **segunda ventana CMD** y ejecutar:

```cmd
cd d:\PROYECTOS\poc-rabbitmq
java -jar producer\target\message-producer-2.0.0.jar
```

Salida esperada:
```
=== MinIO + RabbitMQ PDF Producer (Java 8) ===
Conectando a MinIO: http://192.168.48.201:9000
+ Bucket OK: pdf
Conectando a RabbitMQ: 192.168.48.201:5672
+ RabbitMQ conectado
+ Topologia declarada: exchange=XPDF, queue=QPDF
+ Hilos de procesamiento: 4

--- Escaneando archivos existentes en W:/origen ---
--- Esperando nuevos archivos (Ctrl+C para salir) ---
```

Dejar esta ventana abierta.

---

## Paso 7 — Generar archivos de prueba

Abrir una **tercera ventana CMD** para generar PDFs de prueba.

### Prueba básica: 10 archivos de 1-5 MB

```cmd
cd d:\PROYECTOS\poc-rabbitmq
java -jar producer\target\message-producer-2.0.0.jar generate 10 5 1 5 0
```

Los PDFs se pre-generan en `W:\preload` y luego se copian a `W:\origen`.
El productor detecta los archivos nuevos, los sube a MinIO y publica el mensaje.

Parámetros: `generate [total] [lote] [minMB] [maxMB] [archivos/seg]`

| Parámetro | Descripción |
|---|---|
| total | Número total de archivos a generar |
| lote | Cuántos se copian por lote a `W:\origen` |
| minMB | Tamaño mínimo en MB |
| maxMB | Tamaño máximo en MB |
| archivos/seg | Velocidad de copia (0 = sin límite) |

### Prueba de carga: varios archivos por segundo

```cmd
rem 30 archivos, de 1-3 MB, enviando 3 por segundo
java -jar producer\target\message-producer-2.0.0.jar generate 30 10 1 3 3
```

```cmd
rem 50 archivos, de 5-10 MB, sin límite de velocidad (máxima carga)
java -jar producer\target\message-producer-2.0.0.jar generate 50 10 5 10 0
```

```cmd
rem Simulación cercana a producción: 20 archivos de 30-50 MB
java -jar producer\target\message-producer-2.0.0.jar generate 20 5 30 50 1
```

---

## Paso 8 — Monitorear el progreso

### En la ventana del Productor verás:
```
[SENT] pdf_20260221_103045_0001.pdf | 3.14 MB | a1b2c3d4e5f6... | id=uuid
[SENT] pdf_20260221_103045_0002.pdf | 2.87 MB | 9f8e7d6c5b4a... | id=uuid
[SKIP] Ya existe en MinIO: pdf_20260221_103045_0001.pdf    <-- control anti-duplicado
```

### En la ventana del Consumidor verás:
```
[VALID]  pdf_20260221_103045_0001.pdf | 3.14 MB | a1b2c3d4e5f6...
[VALID]  pdf_20260221_103045_0002.pdf | 2.87 MB | 9f8e7d6c5b4a...
[DUPLICATE] id=uuid | pdf_20260221_103045_0001.pdf         <-- si llega repetido
```

Si hay problemas de integridad verás `[CHECKSUM_MISMATCH]` o `[SIZE_MISMATCH]`.

### En la consola de RabbitMQ (http://192.168.48.201:15672):
- Ir a **Queues** → `QPDF`
- Ver tasa de mensajes entrantes/salientes en tiempo real

### En la consola de MinIO (http://192.168.48.201:9001):
- Ir al bucket `pdf`
- Ver los archivos subidos por el productor

---

## Paso 9 — Generar reporte de integridad final

Cuando el consumidor haya procesado todos los mensajes (la cola `QPDF` quede en 0),
presionar **Ctrl+C** en la ventana del Productor para detenerlo.

Luego ejecutar el comparador de reportes:

```cmd
cd d:\PROYECTOS\poc-rabbitmq
java -jar consumer\target\message-consumer-2.0.0.jar compare
```

Salida esperada:
```
╔════════════════════════════════════════════╗
║     REPORTE FINAL DE INTEGRIDAD            ║
╠════════════════════════════════════════════╣
║  Total enviados:            10             ║
║  Errores de productor:       0             ║
║  Total recibidos:           10             ║
║  Integridad OK:             10             ║
║  Integridad FAIL:            0             ║
║  No recibidos:               0             ║
╠════════════════════════════════════════════╣
║  Tasa de éxito:         100.00%            ║
╚════════════════════════════════════════════╝

RESULTADO: TODOS LOS ARCHIVOS TRANSFERIDOS CORRECTAMENTE
```

El reporte detallado queda en `data\reports\report_final.csv`.

---

## Paso 10 — Revisar los reportes CSV

| Archivo | Contenido |
|---|---|
| `data\reports\report_producer.csv` | messageId, filename, checksum, sizeBytes, timestamp, status |
| `data\reports\report_consumer.csv` | messageId, filename, expectedChecksum, actualChecksum, status, savedPath, timestamp |
| `data\reports\report_final.csv` | Comparación end-to-end: INTEGRITY_OK / INTEGRITY_FAIL / NOT_RECEIVED |

Abrir con Excel o cualquier editor de texto.

---

## Paso 11 — Limpiar para repetir una prueba

```cmd
rem Borrar archivos de prueba anteriores
del /Q W:\origen\*.pdf
del /Q W:\destino\*.pdf
del /Q W:\procesados\*.pdf
del /Q W:\preload\*.pdf
del /Q data\reports\*.csv
```

Para limpiar también el bucket MinIO, ir a la consola http://192.168.48.201:9001
→ bucket `pdf` → seleccionar todos → eliminar.

Para purgar la cola RabbitMQ, ir a http://192.168.48.201:15672
→ Queues → `QPDF` → Purge messages.

---

## Escenarios de prueba recomendados

| # | Escenario | Comando generador | Qué validar |
|---|---|---|---|
| 1 | Archivos pequeños, alta velocidad | `generate 20 10 1 3 5` | Throughput, sin errores |
| 2 | Archivos medianos | `generate 10 5 10 20 2` | Integridad con archivos > 10 MB |
| 3 | Archivos grandes (cerca del límite) | `generate 5 2 30 50 1` | Archivos de 30-50 MB |
| 4 | Máxima carga | `generate 30 10 5 15 0` | Comportamiento bajo carga máxima |
| 5 | Duplicados | Ejecutar `generate 10 5 1 3 0` dos veces seguidas | Verificar `[SKIP]` en productor |

---

## Solución de problemas comunes

### Error: "Connection refused" al conectar a RabbitMQ
- Verificar conectividad: `ping 192.168.48.201`
- Verificar que el puerto 5672 es accesible: `telnet 192.168.48.201 5672`
- Revisar credenciales con `set RABBITMQ_USER=...` y `set RABBITMQ_PASSWORD=...`

### Error: "Access Denied" en MinIO
- Las credenciales predeterminadas son `minioadmin/minioadmin`
- Verificar en la consola http://192.168.48.201:9001
- Ajustar con `set MINIO_ACCESS_KEY=...` y `set MINIO_SECRET_KEY=...`

### Error al compilar con Maven: "Source/target 1.8 not supported"
- Verificar que Maven usa Java 8: `mvn -version` (debe mostrar `Java version: 1.8`)
- Si Maven usa otra JVM: `set JAVA_HOME=C:\ruta\a\jdk1.8`

### El consumidor no recibe mensajes
- Verificar que la cola `QPDF` existe en http://192.168.48.201:15672/#/queues
- Verificar que el exchange `XPDF` está ligado a la cola con routing key `pdf`
- La topología se declara automáticamente al iniciar productor/consumidor

### Archivos en W:\origen no se procesan
- Verificar que el archivo terminó de copiarse (sin extensión `.tmp`)
- El productor monitorea el directorio continuamente; si no procesa, revisar logs

---

## Variables de entorno opcionales

```cmd
rem Ajustar paralelismo del productor (default: 4 hilos)
set PRODUCER_THREADS=8

rem Ajustar paralelismo del consumidor (default: 5)
set CONSUMER_THREADS=10
set CONSUMER_PREFETCH=10

rem Cambiar directorios de datos
set INCOMING_DIR=X:\otra-ruta\entrada
set OUTPUT_DIR=X:\otra-ruta\salida
set PROCESSED_DIR=X:\otra-ruta\procesados
set REPORTS_DIR=X:\otra-ruta\reportes
```
