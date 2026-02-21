# POC: RabbitMQ como Buffer para PDFs con Validación de Integridad

## Descripción

Esta POC demuestra el uso de RabbitMQ como buffer para transferir archivos PDF de hasta 50 MB, garantizando la integridad end-to-end mediante checksums SHA-256.

## Componentes

| Componente | Descripción |
|------------|-------------|
| **Generator** | Genera PDFs de prueba en lotes de 10 con escritura atómica |
| **Producer** | Monitorea carpeta, detecta PDFs completos, envía a RabbitMQ |
| **Consumer** | Recibe PDFs, valida checksum, guarda en filesystem |
| **Comparator** | Compara reportes y genera informe final de integridad |

## Arquitectura

```
┌─────────────┐     ┌─────────────┐     ┌─────────────┐     ┌─────────────┐
│  Generator  │────▶│  Producer   │────▶│  RabbitMQ   │────▶│  Consumer   │
│             │     │             │     │   (buffer)  │     │             │
│ /incoming/  │     │ FileWatcher │     │  lazy queue │     │  /output/   │
└─────────────┘     └─────────────┘     └─────────────┘     └─────────────┘
                           │                                       │
                           ▼                                       ▼
                    report_producer.csv                   report_consumer.csv
                                        │
                                        ▼
                               ┌─────────────┐
                               │  Comparator │
                               │             │
                               │ report_final│
                               └─────────────┘
```

## Formato del Mensaje

- **Content-Type**: `application/pdf`
- **Body**: Contenido binario del PDF (sin Base64)
- **Headers**:
  - `messageId`: UUID único
  - `filename`: Nombre del archivo
  - `checksum`: SHA-256 del contenido
  - `sizeBytes`: Tamaño en bytes
  - `timestamp`: Timestamp ISO 8601

## Ejecución

### 1. Construir las imágenes

```bash
docker-compose build
```

### 2. Iniciar RabbitMQ, Producer y Consumer

```bash
docker-compose up -d
```

Esto inicia:
- RabbitMQ (con UI en http://localhost:15672, user: admin, pass: admin123)
- Producer (monitoreando `/data/incoming`)
- Consumer (guardando en `/data/output`)

### 3. Generar PDFs de prueba

```bash
# Generar 20 PDFs en lotes de 10, de 1-5 MB cada uno
docker-compose --profile generator up generator

# Personalizar: total, batch_size, min_mb, max_mb
docker-compose --profile generator run generator generate 100 10 20 40
```

### 4. Ver logs en tiempo real

```bash
# Ver logs del producer
docker-compose logs -f producer

# Ver logs del consumer
docker-compose logs -f consumer
```

### 5. Generar reporte de comparación

Una vez procesados todos los archivos:

```bash
docker-compose --profile comparator up comparator
```

### 6. Ver reportes

Los reportes se guardan en el volumen `pdf_reports`:

```bash
# Copiar reportes al host
docker cp pdf-consumer:/data/reports/report_consumer.csv ./reports/
docker cp pdf-producer:/data/reports/report_producer.csv ./reports/
docker cp report-comparator:/data/reports/report_final.csv ./reports/
```

O acceder directamente:

```bash
docker-compose exec consumer cat /data/reports/report_consumer.csv
docker-compose exec producer cat /data/reports/report_producer.csv
```

## Reportes

### report_producer.csv

| Campo | Descripción |
|-------|-------------|
| messageId | UUID del mensaje |
| filename | Nombre del archivo |
| checksum | SHA-256 calculado |
| sizeBytes | Tamaño en bytes |
| timestamp | Momento de envío |
| status | SENT / ERROR |

### report_consumer.csv

| Campo | Descripción |
|-------|-------------|
| messageId | UUID del mensaje |
| filename | Nombre del archivo |
| expectedChecksum | Checksum del header |
| actualChecksum | Checksum calculado |
| status | VALID / CHECKSUM_MISMATCH / SIZE_MISMATCH / DUPLICATE |
| savedPath | Ruta donde se guardó |
| timestamp | Momento de recepción |

### report_final.csv

| Campo | Descripción |
|-------|-------------|
| messageId | UUID del mensaje |
| filename | Nombre del archivo |
| producerChecksum | Checksum del productor |
| consumerChecksum | Checksum del consumidor |
| status | INTEGRITY_OK / INTEGRITY_FAIL / NOT_RECEIVED / PRODUCER_ERROR |
| notes | Notas adicionales |

## Volúmenes Docker

| Volumen | Propósito |
|---------|-----------|
| `pdf_incoming` | PDFs generados (entrada del producer) |
| `pdf_processed` | PDFs procesados por el producer |
| `pdf_output` | PDFs guardados por el consumer |
| `pdf_reports` | Reportes CSV |
| `rabbitmq_data` | Datos de RabbitMQ |

## Configuración

### Variables de entorno del Producer

| Variable | Default | Descripción |
|----------|---------|-------------|
| `INCOMING_DIR` | /data/incoming | Carpeta de entrada |
| `PROCESSED_DIR` | /data/processed | Carpeta de procesados |
| `REPORTS_DIR` | /data/reports | Carpeta de reportes |

### Variables de entorno del Consumer

| Variable | Default | Descripción |
|----------|---------|-------------|
| `OUTPUT_DIR` | /data/output | Carpeta de salida |
| `REPORTS_DIR` | /data/reports | Carpeta de reportes |

### Variables de entorno del Generator

| Variable | Default | Descripción |
|----------|---------|-------------|
| `INCOMING_DIR` | /data/incoming | Carpeta donde genera |

## Limpieza

```bash
# Detener todos los servicios
docker-compose down

# Eliminar volúmenes (borra todos los datos)
docker-compose down -v
```

## Solución de Problemas

### El producer no detecta archivos

- Verificar que los archivos tengan extensión `.pdf`
- El producer espera 2 segundos para confirmar que el archivo está completo
- Ver logs: `docker-compose logs producer`

### Errores de checksum

- Verificar que el archivo no se modificó durante la transferencia
- Revisar `report_final.csv` para detalles

### RabbitMQ no inicia

```bash
# Ver logs
docker-compose logs rabbitmq

# Reiniciar
docker-compose restart rabbitmq
```

### Memoria insuficiente

Para archivos muy grandes, ajustar la memoria del contenedor:

```yaml
producer:
  deploy:
    resources:
      limits:
        memory: 4G
```
