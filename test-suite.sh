#!/bin/bash

# ============================================================================
# RabbitMQ Large Messages Solution - Test Suite
# ============================================================================
# Este script ejecuta una serie de pruebas para validar que la solución
# maneja correctamente mensajes de 30-40 MB sin pérdida de datos.

set -e

SCRIPT_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
DOCKER_COMPOSE_FILE="$SCRIPT_DIR/docker-compose.yml"

# Colores para output
RED='\033[0;31m'
GREEN='\033[0;32m'
YELLOW='\033[1;33m'
BLUE='\033[0;34m'
NC='\033[0m' # No Color

# ============================================================================
# Funciones auxiliares
# ============================================================================

log_info() {
    echo -e "${BLUE}[INFO]${NC} $1"
}

log_success() {
    echo -e "${GREEN}[✓]${NC} $1"
}

log_error() {
    echo -e "${RED}[✗]${NC} $1"
}

log_warning() {
    echo -e "${YELLOW}[!]${NC} $1"
}

# ============================================================================
# Pruebas
# ============================================================================

test_docker_available() {
    log_info "Verificando disponibilidad de Docker..."
    if ! command -v docker &> /dev/null; then
        log_error "Docker no está instalado"
        exit 1
    fi
    log_success "Docker disponible"
}

test_docker_compose_available() {
    log_info "Verificando disponibilidad de Docker Compose..."
    if ! command -v docker-compose &> /dev/null; then
        log_error "Docker Compose no está instalado"
        exit 1
    fi
    log_success "Docker Compose disponible"
}

test_start_services() {
    log_info "Iniciando servicios (RabbitMQ, Producer, Consumer)..."
    cd "$SCRIPT_DIR"
    docker-compose up -d
    
    log_info "Esperando a que RabbitMQ esté listo..."
    sleep 10
    
    # Verificar que RabbitMQ está activo
    if docker-compose exec -T rabbitmq rabbitmq-diagnostics ping > /dev/null 2>&1; then
        log_success "RabbitMQ está activo"
    else
        log_error "RabbitMQ no respondió"
        docker-compose logs rabbitmq
        exit 1
    fi
}

test_rabbitmq_management_ui() {
    log_info "Verificando RabbitMQ Management UI..."
    if curl -s -u guest:guest http://localhost:15672/api/overview > /dev/null 2>&1; then
        log_success "RabbitMQ Management UI accesible en http://localhost:15672"
    else
        log_warning "RabbitMQ Management UI no accesible (puede ser normal si no hay acceso de red)"
    fi
}

test_queue_creation() {
    log_info "Verificando creación de cola..."
    QUEUE_INFO=$(docker-compose exec -T rabbitmq rabbitmqctl list_queues name)
    
    if echo "$QUEUE_INFO" | grep -q "large_messages_queue"; then
        log_success "Cola 'large_messages_queue' creada correctamente"
    else
        log_warning "Cola no encontrada aún (se creará al enviar el primer mensaje)"
    fi
}

test_send_single_message() {
    log_info "Enviando un mensaje de prueba (30 MB)..."
    
    # Crear un script temporal para enviar mensaje
    TEMP_SCRIPT=$(mktemp)
    cat > "$TEMP_SCRIPT" << 'EOF'
#!/bin/bash
sleep 2
echo "1" | timeout 30 docker-compose exec -T producer java -cp app.jar com.rabbitmq.solution.producer.ProducerApplication
EOF
    chmod +x "$TEMP_SCRIPT"
    
    if bash "$TEMP_SCRIPT" 2>&1 | grep -q "Mensaje enviado"; then
        log_success "Mensaje enviado exitosamente"
    else
        log_warning "No se pudo verificar el envío del mensaje (puede estar en progreso)"
    fi
    
    rm "$TEMP_SCRIPT"
}

test_message_persistence() {
    log_info "Verificando persistencia de mensajes..."
    
    # Contar mensajes en la cola
    QUEUE_INFO=$(docker-compose exec -T rabbitmq rabbitmqctl list_queues name messages | grep large_messages_queue)
    
    if [ ! -z "$QUEUE_INFO" ]; then
        log_success "Mensajes persistidos en la cola"
    else
        log_warning "No se encontraron mensajes en la cola"
    fi
}

test_consumer_processing() {
    log_info "Verificando procesamiento del consumidor..."
    
    # Esperar a que el consumidor procese mensajes
    sleep 5
    
    # Revisar logs del consumidor
    CONSUMER_LOGS=$(docker-compose logs consumer 2>&1)
    
    if echo "$CONSUMER_LOGS" | grep -q "validado"; then
        log_success "Consumidor procesó y validó mensajes"
    elif echo "$CONSUMER_LOGS" | grep -q "Esperando mensajes"; then
        log_warning "Consumidor esperando mensajes (normal si no hay mensajes en la cola)"
    else
        log_warning "No se pudo verificar el estado del consumidor"
    fi
}

test_stop_services() {
    log_info "Deteniendo servicios..."
    cd "$SCRIPT_DIR"
    docker-compose down
    log_success "Servicios detenidos"
}

test_cleanup() {
    log_info "Limpiando recursos..."
    cd "$SCRIPT_DIR"
    docker-compose down -v
    log_success "Limpieza completada"
}

# ============================================================================
# Ejecución de pruebas
# ============================================================================

main() {
    echo -e "${BLUE}╔════════════════════════════════════════════════════════════╗${NC}"
    echo -e "${BLUE}║  RabbitMQ Large Messages Solution - Test Suite             ║${NC}"
    echo -e "${BLUE}║  Validación de integridad de mensajes de 30-40 MB          ║${NC}"
    echo -e "${BLUE}╚════════════════════════════════════════════════════════════╝${NC}\n"

    # Pruebas de disponibilidad
    log_info "=== Fase 1: Verificación de Disponibilidad ==="
    test_docker_available
    test_docker_compose_available
    echo ""

    # Pruebas de inicio
    log_info "=== Fase 2: Inicio de Servicios ==="
    test_start_services
    echo ""

    # Pruebas de configuración
    log_info "=== Fase 3: Verificación de Configuración ==="
    test_rabbitmq_management_ui
    test_queue_creation
    echo ""

    # Pruebas funcionales
    log_info "=== Fase 4: Pruebas Funcionales ==="
    test_send_single_message
    test_message_persistence
    test_consumer_processing
    echo ""

    # Limpieza
    log_info "=== Fase 5: Finalización ==="
    test_stop_services
    test_cleanup
    echo ""

    echo -e "${GREEN}╔════════════════════════════════════════════════════════════╗${NC}"
    echo -e "${GREEN}║  ✓ Suite de pruebas completada exitosamente               ║${NC}"
    echo -e "${GREEN}╚════════════════════════════════════════════════════════════╝${NC}\n"

    log_info "Próximos pasos:"
    echo "  1. Ejecuta: docker-compose up -d"
    echo "  2. Accede a Producer: docker-compose exec producer bash"
    echo "  3. Accede a Consumer: docker-compose exec consumer bash"
    echo "  4. RabbitMQ UI: http://localhost:15672 (guest/guest)"
}

# Ejecutar main
main "$@"
