# DEPLOY SIDEI - Migración de FTP a RabbitMQ + MinIO

## 1. Contexto del cambio

### 1.1 Problema con FTP

El sistema SIDEI utilizaba FTP para la transmisión y recepción de imágenes PDF entre estaciones. Esta arquitectura presentaba las siguientes limitaciones:

- **6 bloques independientes** con credenciales FTP separadas por cada bloque, generando complejidad en la configuración y mantenimiento
- **Procesamiento secuencial**: cada bloque procesaba un archivo a la vez
- **Sin validación de integridad**: no existía verificación de que el archivo recibido fuera idéntico al enviado
- **Conexiones frágiles**: FTP requería abrir/cerrar conexiones por cada archivo, con reconexiones manuales ante fallos
- **Escalabilidad limitada**: agregar más capacidad requería configurar bloques y credenciales adicionales

### 1.2 Nueva arquitectura: RabbitMQ + MinIO

```
┌─────────────────────────────────────────────────────────────────────┐
│                    ARQUITECTURA RabbitMQ + MinIO                     │
│                                                                     │
│  ESTACIÓN TRANSMISORA (SIDEI)          SERVIDOR CENTRAL             │
│  ┌───────────────────────┐     ┌──────────────────────────────┐     │
│  │ DemTxImagenesRabbitMQ │     │                              │     │
│  │    Controller         │     │   ┌────────┐  ┌──────────┐  │     │
│  │                       │     │   │        │  │          │  │     │
│  │ 1. Lee PDF de disco   │────▶│   │ MinIO  │  │ RabbitMQ │  │     │
│  │ 2. Calcula SHA-256    │     │   │ :9000  │  │ :5672    │  │     │
│  │ 3. Sube PDF a MinIO   │────▶│   │        │  │          │  │     │
│  │ 4. Publica JSON en    │────▶│   │ Bucket │  │  Cola    │  │     │
│  │    cola RabbitMQ       │     │   │imagenes│  │ QRJ60000 │  │     │
│  │ 5. Mueve a Enviadas   │     │   └────────┘  └──────────┘  │     │
│  │ 6. Actualiza BD       │     │        │            │        │     │
│  └───────────────────────┘     └────────┼────────────┼────────┘     │
│                                         │            │              │
│  ESTACIÓN RECEPTORA (SIDEI)             │            │              │
│  ┌───────────────────────┐              │            │              │
│  │ DemRxImagenesRabbitMQ │              │            │              │
│  │    Controller         │              │            │              │
│  │                       │              │            │              │
│  │ 1. Consume mensaje  ◀├──────────────┼────────────┘              │
│  │    JSON de la cola    │              │                           │
│  │ 2. Descarga PDF     ◀├──────────────┘                           │
│  │    desde MinIO        │                                          │
│  │ 3. Recalcula SHA-256  │                                          │
│  │ 4. Valida integridad  │                                          │
│  │ 5. Guarda en disco    │                                          │
│  │ 6. Actualiza BD       │                                          │
│  │ 7. Convierte PDF→TIF  │                                          │
│  └───────────────────────┘                                          │
└─────────────────────────────────────────────────────────────────────┘
```

### 1.3 Mensaje JSON en la cola

Cada mensaje publicado en RabbitMQ contiene:

```json
{
  "messageId": "UUID único",
  "filename": "nombre_archivo.PDF",
  "minioObject": "nombre_archivo.PDF",
  "checksum": "SHA-256 hex del contenido",
  "sizeBytes": 1048576,
  "timestamp": "2026-02-27T10:30:00",
  "producer": "nombre_estacion"
}
```

### 1.4 Mejoras aplicadas respecto a FTP

| Aspecto | FTP (anterior) | RabbitMQ + MinIO (nuevo) |
|---|---|---|
| **Bloques** | 6 bloques independientes con credenciales separadas | 1 worker unificado con thread pool paralelo |
| **Procesamiento** | Secuencial (1 archivo a la vez por bloque) | Paralelo (configurable, por defecto 4 hilos) |
| **Integridad** | Sin validación | SHA-256 end-to-end (productor calcula, consumidor verifica) |
| **Mensajería** | Archivo directo por FTP | JSON con metadatos + archivo en object storage |
| **Reconexión** | Manual por cada archivo | Automática (RabbitMQ automatic recovery) |
| **Duplicados** | Sin control | Detección por messageId |
| **Garantía de entrega** | Ninguna (si falla FTP, se pierde) | ACK/NACK con requeue automático en caso de error |
| **Escalabilidad** | Agregar bloques y credenciales | Solo ajustar `batch.size` y `thread.pool.size` |
| **Almacenamiento** | Temporal en servidor FTP | Persistente en MinIO (object storage S3-compatible) |
| **Thread safety** | Bug en actualización de UI desde hilos background | `Platform.runLater()` correcto en todas las operaciones UI |
| **Logs** | Sin thread safety | `synchronized(logLock)` para acceso concurrente |
| **Contadores** | Variables simples | `AtomicInteger` thread-safe |

---

## 2. Deploy de servicios: RabbitMQ y MinIO

### 2.1 MinIO (Object Storage)

MinIO es un servidor de almacenamiento de objetos compatible con S3. Se utiliza para almacenar los PDFs de forma centralizada, permitiendo que tanto el productor como el consumidor accedan a los archivos mediante URLs.

#### Docker Compose para MinIO

Crear el archivo `docker-compose-minio.yml` en el servidor:

```yaml
services:
  minio:
    image: alpine/minio:RELEASE.2025-10-15T17-29-55Z
    container_name: minio
    user: root
    command: server /data --console-address ":9001"
    ports:
      - "9000:9000" # S3 API
      - "9001:9001" # Console
    environment:
      MINIO_ROOT_USER: [ASIGNAR USUARIO]
      MINIO_ROOT_PASSWORD: [ASIGNAR SECRET]
    volumes:
      - minio_data:/data
    restart: unless-stopped

volumes:
  minio_data:
```

> **Nota:** Reemplazar `[ASIGNAR USUARIO]` y `[ASIGNAR SECRET]` con las credenciales deseadas. El password debe tener al menos 8 caracteres.

#### Levantar MinIO

```bash
# Levantar el contenedor
docker compose -f docker-compose-minio.yml up -d

# Verificar que el contenedor esté corriendo
docker ps | grep minio

# Ver logs del contenedor
docker logs minio
```

#### Puertos expuestos

| Puerto | Protocolo | Descripción |
|---|---|---|
| `9000` | HTTP | API S3 (usado por las aplicaciones SIDEI) |
| `9001` | HTTP | Consola web de administración |

#### Acceso a la consola web

Abrir en el navegador: `http://[IP_SERVIDOR]:9001`

Ingresar con las credenciales configuradas en `MINIO_ROOT_USER` y `MINIO_ROOT_PASSWORD`.

---

### 2.2 RabbitMQ (Message Broker)

RabbitMQ es el broker de mensajería que gestiona las colas de mensajes entre el productor y el consumidor. La versión en uso es **3.11.28**.

#### Docker Compose para RabbitMQ

Crear el archivo `docker-compose-rabbitmq.yml` en el servidor:

```yaml
services:
  rabbitmq:
    image: rabbitmq:3.11.28-management
    container_name: rabbitmq
    ports:
      - "5672:5672"   # AMQP (protocolo de mensajería)
      - "15672:15672" # Management Console (web)
    environment:
      RABBITMQ_DEFAULT_USER: [ASIGNAR USUARIO]
      RABBITMQ_DEFAULT_PASS: [ASIGNAR PASSWORD]
    volumes:
      - rabbitmq_data:/var/lib/rabbitmq
    restart: unless-stopped

volumes:
  rabbitmq_data:
```

> **Nota:** La imagen `rabbitmq:3.11.28-management` incluye el plugin de administración web habilitado por defecto. Reemplazar `[ASIGNAR USUARIO]` y `[ASIGNAR PASSWORD]` con las credenciales deseadas.

#### Levantar RabbitMQ

```bash
# Levantar el contenedor
docker compose -f docker-compose-rabbitmq.yml up -d

# Verificar que el contenedor esté corriendo
docker ps | grep rabbitmq

# Ver logs del contenedor
docker logs rabbitmq
```

#### Alternativa: comando Docker directo (sin Compose)

```bash
docker run -d \
  --name rabbitmq \
  -p 5672:5672 \
  -p 15672:15672 \
  -e RABBITMQ_DEFAULT_USER=[ASIGNAR USUARIO] \
  -e RABBITMQ_DEFAULT_PASS=[ASIGNAR PASSWORD] \
  -v rabbitmq_data:/var/lib/rabbitmq \
  --restart unless-stopped \
  rabbitmq:3.11.28-management
```

#### Puertos expuestos

| Puerto | Protocolo | Descripción |
|---|---|---|
| `5672` | AMQP | Protocolo de mensajería (usado por las aplicaciones SIDEI) |
| `15672` | HTTP | Consola web de administración |

#### Acceso a la consola web

Abrir en el navegador: `http://[IP_SERVIDOR]:15672`

Ingresar con las credenciales configuradas en `RABBITMQ_DEFAULT_USER` y `RABBITMQ_DEFAULT_PASS`.

Desde la consola web se puede verificar:
- Estado de las colas (mensajes pendientes, tasa de consumo)
- Conexiones activas desde las estaciones SIDEI
- Exchanges y bindings configurados

---

## 3. Creación del bucket en MinIO

El bucket `imagenes` es el contenedor de objetos donde se almacenan los PDFs transferidos. Debe crearse antes de usar el sistema.

### Opción A: Desde la consola web

1. Acceder a `http://[IP_SERVIDOR]:9001`
2. Iniciar sesión con las credenciales de administrador
3. En el menú lateral, ir a **Buckets**
4. Clic en **Create Bucket**
5. Nombre del bucket: **`imagenes`**
6. Clic en **Create Bucket**

### Opción B: Usando MinIO Client (mc) desde línea de comandos

```bash
# Configurar alias para el servidor MinIO
mc alias set myminio http://[IP_SERVIDOR]:9000 [USUARIO] [PASSWORD]

# Crear el bucket
mc mb myminio/imagenes

# Verificar que se creó correctamente
mc ls myminio/
```

### Opción C: Usando Docker exec

```bash
# Ejecutar dentro del contenedor de MinIO
docker exec -it minio mc alias set local http://localhost:9000 [USUARIO] [PASSWORD]
docker exec -it minio mc mb local/imagenes
docker exec -it minio mc ls local/
```

> **Importante:** El nombre del bucket debe coincidir exactamente con el valor configurado en el parámetro `sendi.minio.bucket` (por defecto: `imagenes`).

---

## 4. Configuración de parámetros en SIDEI

Los parámetros de conexión a RabbitMQ y MinIO se configuran en la tabla `PARAMETROS` de la base de datos Oracle del SIDEI. Estos valores son cargados al inicio del sistema por `MainSigmaController.setearParametrosGlobales()`.

### 4.1 Parámetros de RabbitMQ

| Parámetro | Valor | Descripción |
|---|---|---|
| `sendi.rabbit.ip` | `[IP DE RABBIT MQ]` | Dirección IP del servidor donde corre RabbitMQ |
| `sendi.rabbit.port` | `[PUERTO]` | Puerto AMQP. Por defecto: **5672** |
| `sendi.rabbit.user` | `[USUARIO]` | Usuario de RabbitMQ (el configurado en el Docker) |
| `sendi.rabbit.password` | `[PASSWORD]` | Password de RabbitMQ (el configurado en el Docker) |
| `sendi.rabbit.queue` | `QRJ60000` | Nombre de la cola de mensajes |
| `sendi.rabbit.exchange` | `XQRJ60000` | Nombre del exchange (direct) |
| `sendi.rabbit.routing.key` | `qrj60000` | Routing key para el binding exchange→cola |

### 4.2 Parámetros de MinIO

| Parámetro | Valor | Descripción |
|---|---|---|
| `sendi.minio.endpoint` | `http://[IP]:9000` | URL del API S3 de MinIO. Ejemplo: `http://192.168.48.201:9000` |
| `sendi.minio.access.key` | `[USUARIO]` | Access key (usuario MinIO configurado en el Docker) |
| `sendi.minio.secret-key` | `[PASSWORD]` | Secret key (password MinIO configurado en el Docker) |
| `sendi.minio.bucket` | `imagenes` | Nombre del bucket creado en el paso 3 |
| `sendi.minio.batch.size` | `20` | Cantidad máxima de archivos/mensajes por ciclo de procesamiento |
| `sendi.minio.thread.pool.size` | `4` | Número de hilos paralelos para procesamiento concurrente |

### 4.3 SQL para insertar parámetros en BD Oracle

```sql
-- Parámetros RabbitMQ
INSERT INTO PARAMETROS (NOMBREPARAM, VALORPARAM, DESCPARAM)
VALUES ('sendi.rabbit.ip', '[IP DE RABBIT MQ]', 'IP del servidor RabbitMQ');

INSERT INTO PARAMETROS (NOMBREPARAM, VALORPARAM, DESCPARAM)
VALUES ('sendi.rabbit.port', '5672', 'Puerto AMQP de RabbitMQ');

INSERT INTO PARAMETROS (NOMBREPARAM, VALORPARAM, DESCPARAM)
VALUES ('sendi.rabbit.user', '[USUARIO]', 'Usuario de conexion RabbitMQ');

INSERT INTO PARAMETROS (NOMBREPARAM, VALORPARAM, DESCPARAM)
VALUES ('sendi.rabbit.password', '[PASSWORD]', 'Password de conexion RabbitMQ');

INSERT INTO PARAMETROS (NOMBREPARAM, VALORPARAM, DESCPARAM)
VALUES ('sendi.rabbit.queue', 'QRJ60000', 'Nombre de la cola RabbitMQ');

INSERT INTO PARAMETROS (NOMBREPARAM, VALORPARAM, DESCPARAM)
VALUES ('sendi.rabbit.exchange', 'XQRJ60000', 'Nombre del exchange RabbitMQ');

INSERT INTO PARAMETROS (NOMBREPARAM, VALORPARAM, DESCPARAM)
VALUES ('sendi.rabbit.routing.key', 'qrj60000', 'Routing key para binding exchange-cola');

-- Parámetros MinIO
INSERT INTO PARAMETROS (NOMBREPARAM, VALORPARAM, DESCPARAM)
VALUES ('sendi.minio.endpoint', 'http://[IP]:9000', 'Endpoint API S3 de MinIO');

INSERT INTO PARAMETROS (NOMBREPARAM, VALORPARAM, DESCPARAM)
VALUES ('sendi.minio.access.key', '[USUARIO]', 'Access key de MinIO');

INSERT INTO PARAMETROS (NOMBREPARAM, VALORPARAM, DESCPARAM)
VALUES ('sendi.minio.secret-key', '[PASSWORD]', 'Secret key de MinIO');

INSERT INTO PARAMETROS (NOMBREPARAM, VALORPARAM, DESCPARAM)
VALUES ('sendi.minio.bucket', 'imagenes', 'Nombre del bucket en MinIO');

INSERT INTO PARAMETROS (NOMBREPARAM, VALORPARAM, DESCPARAM)
VALUES ('sendi.minio.batch.size', '20', 'Archivos por lote de procesamiento');

INSERT INTO PARAMETROS (NOMBREPARAM, VALORPARAM, DESCPARAM)
VALUES ('sendi.minio.thread.pool.size', '4', 'Hilos paralelos de procesamiento');

COMMIT;
```

> **Importante:** Reemplazar los valores entre corchetes `[...]` con los valores reales del ambiente de despliegue.

### 4.4 Topología RabbitMQ

La topología (exchange, queue y binding) se crea automáticamente al iniciar los controladores SIDEI. Sin embargo, también se puede crear manualmente desde la consola web de RabbitMQ:

```
Exchange: XQRJ60000 (tipo: direct, durable: true)
    │
    │ routing_key = "qrj60000"
    ▼
Queue: QRJ60000 (durable: true)
```

Las declaraciones son **idempotentes**: si ya existen, no se modifican ni generan error.

### 4.5 Verificación post-despliegue

1. **MinIO**: Acceder a `http://[IP]:9001` → verificar que el bucket `imagenes` existe
2. **RabbitMQ**: Acceder a `http://[IP]:15672` → verificar que la cola `QRJ60000` aparece en la sección Queues
3. **SIDEI Transmisión**: Abrir la opción "Transmisión de Imágenes con Rabbit MQ" → verificar en el log: `Conectado a MinIO: ... | RabbitMQ: ...`
4. **SIDEI Recepción**: Abrir la opción "Recepción de Imágenes con Rabbit MQ" → verificar en el log que consume mensajes de la cola
5. **Integridad**: Enviar un PDF de prueba y verificar en el log del receptor que aparece `SHA-256 OK`
