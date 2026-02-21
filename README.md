# RabbitMQ Large Messages Solution

**Solución completa para manejar mensajes de 30-40 MB en RabbitMQ sin pérdida de datos**

## 🚀 Inicio Rápido

### 1. Requisitos
- Docker 20.10+
- Docker Compose 1.29+
- 8 GB RAM (mínimo 4 GB)

### 2. Desplegar

```bash
# Construir imágenes
docker-compose build

# Iniciar servicios
docker-compose up -d

# Verificar estado
docker-compose ps
```

### 3. Usar

```bash
# Acceder al productor
docker-compose exec producer bash
java -cp app.jar com.rabbitmq.solution.producer.ProducerApplication

# En otra terminal, ver consumidor
docker-compose logs -f consumer
```

### 4. Monitorear

- **RabbitMQ UI**: http://localhost:15672 (guest/guest)
- **Logs Producer**: `docker-compose logs producer`
- **Logs Consumer**: `docker-compose logs consumer`

---

## 📁 Estructura

```
├── ProducerApplication.java       # Productor (Java 21)
├── ConsumerApplication.java       # Consumidor (Java 21)
├── producer-pom.xml               # Maven POM productor
├── consumer-pom.xml               # Maven POM consumidor
├── Dockerfile.producer            # Dockerfile productor
├── Dockerfile.consumer            # Dockerfile consumidor
├── docker-compose.yml             # Orquestación
├── rabbitmq.conf                  # Config RabbitMQ
├── test-suite.sh                  # Pruebas automatizadas
└── GUIA_DESPLIEGUE.md            # Guía completa
```

---

## 🔍 Características

✅ **Mensajes de 30-40 MB**: Soporte nativo sin limitaciones
✅ **Validación de Integridad**: Checksum SHA-256 automático
✅ **Persistencia**: Almacenamiento en disco
✅ **Recuperación**: Tolerancia a fallos
✅ **Monitoreo**: Estadísticas detalladas
✅ **Java 21**: Usando Eclipse Temurin (open-source)

---

## 📊 Componentes

| Componente | Descripción | Puerto |
|---|---|---|
| **RabbitMQ** | Message broker | 5672, 15672 |
| **Producer** | Genera mensajes 30-40 MB | Interno |
| **Consumer** | Recibe y valida mensajes | Interno |

---

## 🧪 Pruebas

```bash
# Ejecutar suite de pruebas
chmod +x test-suite.sh
./test-suite.sh
```

---

## 📖 Documentación

Para instrucciones detalladas, ver [GUIA_DESPLIEGUE.md](./GUIA_DESPLIEGUE.md)

---

## 🛑 Detener

```bash
# Detener servicios
docker-compose stop

# Detener y eliminar todo
docker-compose down -v
```

---

## 🐛 Troubleshooting

### RabbitMQ no inicia
```bash
docker-compose logs rabbitmq
# Aumentar memoria disponible en el sistema
```

### Mensajes no se reciben
```bash
docker-compose restart consumer
docker-compose logs consumer
```

### Error de memoria
```bash
# Aumentar JVM memory en Dockerfile
# java -Xmx4g -Xms2g
docker-compose build --no-cache
```

---

## 📝 Casos de Uso

✅ Transferencia de archivos grandes
✅ Procesamiento de documentos
✅ Integración de sistemas
✅ Archivos de datos masivos
✅ Backups y replicación

---

## ⚖️ Licencia

Esta solución utiliza software open-source:
- **RabbitMQ**: Mozilla Public License 2.0
- **Java 21 (Eclipse Temurin)**: GPL v2 with Classpath Exception
- **Docker**: Apache License 2.0

---

## 📞 Soporte

Para más información:
- [RabbitMQ Docs](https://www.rabbitmq.com/documentation.html)
- [Docker Docs](https://docs.docker.com/)
- [Java 21 Docs](https://docs.oracle.com/en/java/javase/21/)

---

**Última actualización**: 29 de enero de 2026
**Versión**: 1.0.0
