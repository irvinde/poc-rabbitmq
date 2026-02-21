# Guía Completa de Despliegue y Pruebas
## RabbitMQ Large Messages Solution - Java 21

---

## 📋 Tabla de Contenidos

1. [Requisitos Previos](#requisitos-previos)
2. [Estructura del Proyecto](#estructura-del-proyecto)
3. [Despliegue con Docker Compose](#despliegue-con-docker-compose)
4. [Uso de la Aplicación](#uso-de-la-aplicación)
5. [Suite de Pruebas](#suite-de-pruebas)
6. [Validación de Integridad](#validación-de-integridad)
7. [Monitoreo y Troubleshooting](#monitoreo-y-troubleshooting)
8. [Casos de Prueba Avanzados](#casos-de-prueba-avanzados)

---

## Requisitos Previos

### Software Requerido
- **Docker**: v20.10 o superior
- **Docker Compose**: v1.29 o superior
- **Git**: para clonar el repositorio (opcional)

### Recursos Mínimos Recomendados
- **CPU**: 4 núcleos
- **RAM**: 8 GB (mínimo 4 GB)
- **Almacenamiento**: 50 GB libres

### Verificación de Requisitos

```bash
# Verificar Docker
docker --version
# Salida esperada: Docker version 20.10.x o superior

# Verificar Docker Compose
docker-compose --version
# Salida esperada: Docker Compose version 1.29.x o superior
```

---

## Estructura del Proyecto

```
rabbitmq-solution/
├── ProducerApplication.java       # Aplicación productora (Java 21)
├── ConsumerApplication.java       # Aplicación consumidora (Java 21)
├── producer-pom.xml               # Maven POM para productora
├── consumer-pom.xml               # Maven POM para consumidora
├── Dockerfile.producer            # Dockerfile para productora
├── Dockerfile.consumer            # Dockerfile para consumidora
├── docker-compose.yml             # Orquestación de servicios
├── rabbitmq.conf                  # Configuración de RabbitMQ
├── test-suite.sh                  # Suite de pruebas automatizadas
└── GUIA_DESPLIEGUE.md            # Esta guía
```

### Descripción de Componentes

| Componente | Descripción | Puerto |
|---|---|---|
| **RabbitMQ** | Message broker con soporte para mensajes de 50 MB | 5672 (AMQP), 15672 (UI) |
| **Producer** | Aplicación que genera mensajes de 30-40 MB | Interno |
| **Consumer** | Aplicación que recibe y valida mensajes | Interno |

---

## Despliegue con Docker Compose

### Paso 1: Preparar el Entorno

```bash
# Navegar al directorio del proyecto
cd /path/to/rabbitmq-solution

# Verificar que todos los archivos están presentes
ls -la
```

### Paso 2: Construir las Imágenes

```bash
# Construir todas las imágenes
docker-compose build

# Salida esperada:
# Building rabbitmq
# Building producer
# Building consumer
# Successfully built...
```

### Paso 3: Iniciar los Servicios

```bash
# Iniciar los servicios en segundo plano
docker-compose up -d

# Verificar que los servicios están corriendo
docker-compose ps

# Salida esperada:
# NAME                    STATUS
# rabbitmq-broker         Up (healthy)
# message-producer        Up
# message-consumer        Up
```

### Paso 4: Verificar Conectividad

```bash
# Verificar que RabbitMQ está respondiendo
docker-compose exec rabbitmq rabbitmq-diagnostics ping

# Salida esperada: ping succeeded

# Ver logs de RabbitMQ
docker-compose logs rabbitmq | tail -20

# Ver logs del consumidor
docker-compose logs consumer | tail -20
```

---

## Uso de la Aplicación

### Acceder a la Aplicación Productora

```bash
# Entrar al contenedor del productor
docker-compose exec producer bash

# Dentro del contenedor, ejecutar la aplicación
java -cp app.jar com.rabbitmq.solution.producer.ProducerApplication

# Salida esperada:
# === RabbitMQ Message Producer (Java 21) ===
# Generador de mensajes grandes (30-40 MB) con validación de integridad
# 
# ✓ Conectado a RabbitMQ
# 
# --- Opciones ---
# 1. Enviar un mensaje de 30 MB
# 2. Enviar un mensaje de 40 MB
# 3. Enviar múltiples mensajes (prueba de carga)
# 4. Enviar mensaje con contenido personalizado
# 5. Salir
#
# Selecciona una opción:
```

### Opciones del Productor

#### Opción 1: Enviar Mensaje de 30 MB

```
Selecciona una opción: 1

--- Enviando mensaje de 30 MB ---
✓ Mensaje enviado exitosamente
  - ID: a1b2c3d4-e5f6-47g8-h9i0-j1k2l3m4n5o6
  - Tamaño: 30 MB
  - Checksum: 5a7f8c9d0e1f2a3b4c5d6e7f8a9b0c1d
  - Timestamp: 2026-01-29T23:30:45.123456
```

#### Opción 2: Enviar Mensaje de 40 MB

```
Selecciona una opción: 2

--- Enviando mensaje de 40 MB ---
✓ Mensaje enviado exitosamente
  - ID: b2c3d4e5-f6g7-48h9-i0j1-k2l3m4n5o6p7
  - Tamaño: 40 MB
  - Checksum: 6b8g9d0e1f2a3b4c5d6e7f8a9b0c1d2e
  - Timestamp: 2026-01-29T23:31:15.654321
```

#### Opción 3: Enviar Múltiples Mensajes

```
Selecciona una opción: 3

¿Cuántos mensajes deseas enviar? 5

--- Enviando 5 mensajes ---
  [1/5] Mensaje enviado - ID: c3d4e5f6-g7h8-49i0-j1k2-l3m4n5o6p7q8 - Tamaño: 30 MB
  [2/5] Mensaje enviado - ID: d4e5f6g7-h8i9-50j1-k2l3-m4n5o6p7q8r9 - Tamaño: 31 MB
  [3/5] Mensaje enviado - ID: e5f6g7h8-i9j0-51k2-l3m4-n5o6p7q8r9s0 - Tamaño: 32 MB
  [4/5] Mensaje enviado - ID: f6g7h8i9-j0k1-52l3-m4n5-o6p7q8r9s0t1 - Tamaño: 33 MB
  [5/5] Mensaje enviado - ID: g7h8i9j0-k1l2-53m4-n5o6-p7q8r9s0t1u2 - Tamaño: 34 MB

✓ Todos los mensajes enviados exitosamente
```

#### Opción 4: Mensaje Personalizado

```
Selecciona una opción: 4

Ingresa el tamaño del mensaje en MB (30-40): 35

--- Enviando mensaje de 35 MB ---
✓ Mensaje enviado exitosamente
  - ID: h8i9j0k1-l2m3-54n5-o6p7-q8r9s0t1u2v3
  - Tamaño: 35 MB
  - Checksum: 7c9h0e1f2a3b4c5d6e7f8a9b0c1d2e3f
  - Timestamp: 2026-01-29T23:32:00.987654
```

### Monitorear el Consumidor

```bash
# En otra terminal, ver logs del consumidor
docker-compose logs -f consumer

# Salida esperada:
# === RabbitMQ Message Consumer (Java 21) ===
# Consumidor de mensajes grandes con validación de integridad
#
# ✓ Conectado a RabbitMQ
# Esperando mensajes... (Presiona Ctrl+C para salir)
#
# ✓ Mensaje recibido y validado
#   - ID: a1b2c3d4-e5f6-47g8-h9i0-j1k2l3m4n5o6
#   - Tamaño: 30 MB
#   - Checksum: 5a7f8c9d0e1f2a3b4c5d6e7f8a9b0c1d
#   - Timestamp: 2026-01-29T23:30:45.123456
#   - Recibido: 2026-01-29T23:30:50.234567
```

---

## Suite de Pruebas

### Ejecutar Pruebas Automatizadas

```bash
# Hacer el script ejecutable
chmod +x test-suite.sh

# Ejecutar la suite de pruebas
./test-suite.sh

# Salida esperada:
# ╔════════════════════════════════════════════════════════════╗
# ║  RabbitMQ Large Messages Solution - Test Suite             ║
# ║  Validación de integridad de mensajes de 30-40 MB          ║
# ╚════════════════════════════════════════════════════════════╝
#
# [INFO] === Fase 1: Verificación de Disponibilidad ===
# [✓] Docker disponible
# [✓] Docker Compose disponible
#
# [INFO] === Fase 2: Inicio de Servicios ===
# [✓] RabbitMQ está activo
# ...
```

---

## Validación de Integridad

### Concepto de Checksum

La solución utiliza **SHA-256** para validar la integridad de cada mensaje:

1. **Productor**: Calcula el checksum del contenido antes de enviar
2. **Mensaje**: Se incluye el checksum en los metadatos del mensaje
3. **Consumidor**: Recalcula el checksum y lo compara con el original
4. **Validación**: Si los checksums coinciden, el mensaje es íntegro

### Ejemplo de Validación

```
Mensaje Original:
- Contenido: 30 MB de datos
- Checksum: 5a7f8c9d0e1f2a3b4c5d6e7f8a9b0c1d

Mensaje Recibido:
- Contenido: 30 MB de datos (después de transmisión)
- Checksum Calculado: 5a7f8c9d0e1f2a3b4c5d6e7f8a9b0c1d

Resultado: ✓ ÍNTEGRO (checksums coinciden)
```

### Casos de Validación

#### Caso 1: Mensaje Íntegro

```
✓ Mensaje recibido y validado
  - ID: a1b2c3d4-e5f6-47g8-h9i0-j1k2l3m4n5o6
  - Tamaño: 30 MB
  - Checksum: 5a7f8c9d0e1f2a3b4c5d6e7f8a9b0c1d
```

#### Caso 2: Integridad Comprometida (Simulación)

```
❌ INTEGRIDAD COMPROMETIDA
  - ID: b2c3d4e5-f6g7-48h9-i0j1-k2l3m4n5o6p7
  - Checksum esperado: 6b8g9d0e1f2a3b4c5d6e7f8a9b0c1d2e
  - Checksum actual: 9z9z9z9z9z9z9z9z9z9z9z9z9z9z9z9z
  - Tamaño esperado: 40000000 bytes
  - Tamaño actual: 39999999 bytes
```

---

## Monitoreo y Troubleshooting

### RabbitMQ Management UI

Accede a la interfaz de administración en: **http://localhost:15672**

**Credenciales por defecto:**
- Usuario: `guest`
- Contraseña: `guest`

**Información disponible:**
- Conexiones activas
- Canales
- Colas y mensajes
- Consumidores
- Nodos del cluster
- Estadísticas de rendimiento

### Comandos de Diagnóstico

```bash
# Verificar estado de RabbitMQ
docker-compose exec rabbitmq rabbitmq-diagnostics status

# Listar colas
docker-compose exec rabbitmq rabbitmqctl list_queues name messages consumers

# Listar conexiones
docker-compose exec rabbitmq rabbitmqctl list_connections

# Listar canales
docker-compose exec rabbitmq rabbitmqctl list_channels

# Ver estadísticas de memoria
docker-compose exec rabbitmq rabbitmq-diagnostics memory_breakdown
```

### Problemas Comunes

#### Problema 1: RabbitMQ no inicia

```bash
# Verificar logs
docker-compose logs rabbitmq

# Solución: Aumentar memoria disponible
# Editar docker-compose.yml y aumentar límites de memoria
```

#### Problema 2: Mensajes no se reciben

```bash
# Verificar que la cola existe
docker-compose exec rabbitmq rabbitmqctl list_queues

# Verificar que el consumidor está conectado
docker-compose logs consumer

# Reiniciar consumidor
docker-compose restart consumer
```

#### Problema 3: Error de memoria en Producer/Consumer

```bash
# Aumentar memoria JVM en Dockerfile
# Cambiar: java -Xmx2g -Xms1g
# A: java -Xmx4g -Xms2g

# Reconstruir imágenes
docker-compose build --no-cache
```

---

## Casos de Prueba Avanzados

### Prueba 1: Resistencia a Fallos

**Objetivo**: Validar que los mensajes no se pierden si RabbitMQ se reinicia

```bash
# Terminal 1: Iniciar servicios
docker-compose up -d

# Terminal 2: Enviar mensajes
docker-compose exec producer bash
java -cp app.jar com.rabbitmq.solution.producer.ProducerApplication
# Seleccionar opción 3 (múltiples mensajes)
# Enviar 10 mensajes

# Terminal 3: Monitorear consumidor
docker-compose logs -f consumer

# Terminal 1: Reiniciar RabbitMQ mientras se procesan mensajes
docker-compose restart rabbitmq

# Esperado: Los mensajes se procesan sin pérdida
```

### Prueba 2: Carga Sostenida

**Objetivo**: Validar rendimiento con envío continuo de mensajes

```bash
# Crear script de carga
cat > load-test.sh << 'EOF'
#!/bin/bash
for i in {1..50}; do
    echo "3" | docker-compose exec -T producer java -cp app.jar \
        com.rabbitmq.solution.producer.ProducerApplication
    sleep 2
done
EOF

chmod +x load-test.sh

# Ejecutar prueba
./load-test.sh

# Monitorear
docker-compose logs -f consumer
```

### Prueba 3: Validación de Integridad Bajo Presión

**Objetivo**: Verificar que la integridad se mantiene bajo carga

```bash
# Enviar múltiples mensajes de 40 MB
docker-compose exec producer bash
java -cp app.jar com.rabbitmq.solution.producer.ProducerApplication

# Seleccionar opción 3
# Enviar 20 mensajes de 40 MB

# Verificar en logs del consumidor
docker-compose logs consumer | grep "INTEGRIDAD"

# Esperado: 0 mensajes con integridad comprometida
```

### Prueba 4: Recuperación de Fallos de Red

**Objetivo**: Simular desconexión de red y validar recuperación

```bash
# Desconectar producer de la red
docker network disconnect rabbitmq-solution_rabbitmq_network message-producer

# Esperar 30 segundos
sleep 30

# Reconectar
docker network connect rabbitmq-solution_rabbitmq_network message-producer

# Intentar enviar mensaje
docker-compose exec producer bash
java -cp app.jar com.rabbitmq.solution.producer.ProducerApplication

# Esperado: Conexión se reestablece y mensajes se envían correctamente
```

---

## Limpieza y Mantenimiento

### Detener Servicios

```bash
# Detener servicios sin eliminar volúmenes
docker-compose stop

# Detener y eliminar contenedores
docker-compose down

# Detener, eliminar contenedores y volúmenes
docker-compose down -v
```

### Limpiar Recursos

```bash
# Eliminar imágenes construidas
docker-compose down --rmi all

# Limpiar datos de RabbitMQ
docker volume rm rabbitmq-solution_rabbitmq_data

# Limpiar todo (contenedores, imágenes, volúmenes)
docker-compose down -v --rmi all
```

---

## Conclusión

Esta solución proporciona una forma confiable y validada de manejar mensajes de 30-40 MB en RabbitMQ, garantizando:

✅ **Integridad de Datos**: Validación mediante checksum SHA-256
✅ **Persistencia**: Almacenamiento en disco
✅ **Escalabilidad**: Soporte para múltiples productores/consumidores
✅ **Monitoreo**: Estadísticas detalladas de procesamiento
✅ **Recuperación**: Tolerancia a fallos de red y reinicio de servicios

Para más información, consulta la documentación oficial:
- [RabbitMQ Documentation](https://www.rabbitmq.com/documentation.html)
- [Docker Documentation](https://docs.docker.com/)
- [Java 21 Documentation](https://docs.oracle.com/en/java/javase/21/)
