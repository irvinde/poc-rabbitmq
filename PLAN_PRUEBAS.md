# Plan de Pruebas - Validación de Pérdida de Mensajes

## Objetivo General

Validar que la solución RabbitMQ + Java 21 **NO pierde mensajes** de 30-40 MB bajo diferentes condiciones operacionales, y que la **integridad de datos se mantiene íntegra** durante todo el ciclo de vida del mensaje.

---

## Prueba 1: Envío y Recepción Básica

### Descripción
Validar que un mensaje de 30 MB se envía correctamente y se recibe sin alteraciones.

### Pasos

1. **Iniciar servicios**
```bash
cd /home/ubuntu/rabbitmq-solution
docker-compose up -d
docker-compose ps  # Verificar que todos están "Up"
```

2. **Enviar un mensaje de 30 MB**
```bash
docker-compose exec producer bash
java -cp app.jar com.rabbitmq.solution.producer.ProducerApplication
# Seleccionar opción 1 (30 MB)
# Copiar el ID del mensaje
```

3. **Verificar recepción**
```bash
# En otra terminal
docker-compose logs -f consumer
# Buscar el mensaje con el ID copiado
# Verificar que dice "✓ Mensaje recibido y validado"
```

### Criterios de Éxito
- ✅ Mensaje enviado exitosamente
- ✅ Mensaje recibido y validado
- ✅ Checksums coinciden
- ✅ Tamaño correcto (30 MB)

---

## Prueba 2: Envío de Mensaje de 40 MB

### Descripción
Validar que un mensaje de 40 MB (máximo del rango) se maneja correctamente.

### Pasos

1. **Enviar mensaje de 40 MB**
```bash
docker-compose exec producer bash
java -cp app.jar com.rabbitmq.solution.producer.ProducerApplication
# Seleccionar opción 2 (40 MB)
```

2. **Verificar recepción**
```bash
docker-compose logs consumer | grep "40 MB"
```

### Criterios de Éxito
- ✅ Mensaje de 40 MB se envía sin error
- ✅ Se recibe correctamente
- ✅ Integridad validada

---

## Prueba 3: Múltiples Mensajes Consecutivos

### Descripción
Validar que múltiples mensajes se procesan sin pérdida ni corrupción.

### Pasos

1. **Enviar 10 mensajes**
```bash
docker-compose exec producer bash
java -cp app.jar com.rabbitmq.solution.producer.ProducerApplication
# Seleccionar opción 3
# Ingresar: 10
```

2. **Monitorear procesamiento**
```bash
docker-compose logs -f consumer
# Esperar a que procese todos los 10 mensajes
```

3. **Verificar estadísticas**
```bash
docker-compose logs consumer | tail -20
# Buscar: "Mensajes recibidos: 10"
# Buscar: "Mensajes validados: 10"
# Buscar: "Mensajes con error: 0"
```

### Criterios de Éxito
- ✅ Se envían 10 mensajes
- ✅ Se reciben 10 mensajes
- ✅ Se validan 10 mensajes
- ✅ 0 mensajes con error
- ✅ Tasa de éxito: 100%

---

## Prueba 4: Reinicio de RabbitMQ Durante Procesamiento

### Descripción
Validar que los mensajes se recuperan si RabbitMQ se reinicia.

### Pasos

1. **Enviar 5 mensajes**
```bash
docker-compose exec producer bash
java -cp app.jar com.rabbitmq.solution.producer.ProducerApplication
# Seleccionar opción 3
# Ingresar: 5
```

2. **Esperar a que se procesen 2-3 mensajes**
```bash
docker-compose logs -f consumer
# Esperar a que vea "Mensaje recibido y validado" 2-3 veces
```

3. **Reiniciar RabbitMQ**
```bash
# En otra terminal
docker-compose restart rabbitmq
```

4. **Verificar recuperación**
```bash
# El consumidor debe reconectarse automáticamente
docker-compose logs -f consumer
# Debe continuar procesando los mensajes restantes
```

5. **Verificar estadísticas finales**
```bash
# Presionar Ctrl+C en el consumidor para ver estadísticas
# Debe mostrar: 5 mensajes recibidos, 5 validados, 0 errores
```

### Criterios de Éxito
- ✅ Consumidor se reconecta automáticamente
- ✅ Se procesan todos los 5 mensajes
- ✅ No hay pérdida de mensajes
- ✅ Tasa de éxito: 100%

---

## Prueba 5: Reinicio del Consumidor

### Descripción
Validar que los mensajes se reprocessan si el consumidor se reinicia.

### Pasos

1. **Enviar 5 mensajes**
```bash
docker-compose exec producer bash
java -cp app.jar com.rabbitmq.solution.producer.ProducerApplication
# Seleccionar opción 3
# Ingresar: 5
```

2. **Esperar a que se procesen 2 mensajes**
```bash
docker-compose logs -f consumer
```

3. **Reiniciar consumidor**
```bash
docker-compose restart consumer
```

4. **Verificar reprocessamiento**
```bash
docker-compose logs -f consumer
# Debe procesar los 3 mensajes restantes
# Los 2 anteriores ya fueron confirmados (ACK)
```

### Criterios de Éxito
- ✅ Consumidor se reinicia correctamente
- ✅ Se procesan todos los mensajes pendientes
- ✅ No hay duplicados (por ACK)
- ✅ Tasa de éxito: 100%

---

## Prueba 6: Desconexión de Red

### Descripción
Validar que el productor se reconecta si hay desconexión de red.

### Pasos

1. **Desconectar producer de la red**
```bash
docker network disconnect rabbitmq-solution_rabbitmq_network message-producer
```

2. **Intentar enviar mensaje**
```bash
docker-compose exec producer bash
java -cp app.jar com.rabbitmq.solution.producer.ProducerApplication
# Seleccionar opción 1
# Debe fallar con timeout
```

3. **Reconectar**
```bash
docker network connect rabbitmq-solution_rabbitmq_network message-producer
```

4. **Reintentar envío**
```bash
docker-compose exec producer bash
java -cp app.jar com.rabbitmq.solution.producer.ProducerApplication
# Seleccionar opción 1
# Debe conectarse y enviar exitosamente
```

### Criterios de Éxito
- ✅ Productor detecta desconexión
- ✅ Se reconecta automáticamente
- ✅ Mensaje se envía correctamente
- ✅ No hay pérdida de datos

---

## Prueba 7: Carga Sostenida (Stress Test)

### Descripción
Validar que la solución mantiene integridad bajo carga sostenida.

### Pasos

1. **Crear script de carga**
```bash
cat > /tmp/load-test.sh << 'EOF'
#!/bin/bash
for i in {1..20}; do
    echo "Enviando mensaje $i..."
    docker-compose exec -T producer bash -c 'echo "1" | java -cp app.jar com.rabbitmq.solution.producer.ProducerApplication' &
    sleep 1
done
wait
EOF
chmod +x /tmp/load-test.sh
```

2. **Ejecutar prueba de carga**
```bash
cd /home/ubuntu/rabbitmq-solution
/tmp/load-test.sh
```

3. **Monitorear procesamiento**
```bash
docker-compose logs -f consumer
# Esperar a que procese todos los 20 mensajes
```

4. **Verificar integridad**
```bash
docker-compose logs consumer | grep "INTEGRIDAD"
# No debe haber ningún resultado (0 errores)
```

### Criterios de Éxito
- ✅ Se envían 20 mensajes
- ✅ Se reciben 20 mensajes
- ✅ Se validan 20 mensajes
- ✅ 0 mensajes con error
- ✅ 0 integridades comprometidas
- ✅ Tasa de éxito: 100%

---

## Prueba 8: Variación de Tamaños

### Descripción
Validar que mensajes de diferentes tamaños (30-40 MB) se manejan correctamente.

### Pasos

1. **Enviar mensajes de diferentes tamaños**
```bash
docker-compose exec producer bash
java -cp app.jar com.rabbitmq.solution.producer.ProducerApplication
# Seleccionar opción 4 (personalizado)
# Enviar: 30 MB
# Repetir con: 32, 35, 38, 40 MB
```

2. **Verificar procesamiento**
```bash
docker-compose logs consumer | grep "Tamaño:"
# Debe mostrar todos los tamaños: 30, 32, 35, 38, 40 MB
```

3. **Verificar integridad**
```bash
docker-compose logs consumer | grep "validado"
# Debe mostrar 5 mensajes validados
```

### Criterios de Éxito
- ✅ Se envían 5 mensajes de diferentes tamaños
- ✅ Se reciben todos
- ✅ Se validan todos
- ✅ Tasa de éxito: 100%

---

## Prueba 9: Monitoreo de Memoria

### Descripción
Validar que la solución no tiene fugas de memoria bajo carga.

### Pasos

1. **Obtener uso inicial de memoria**
```bash
docker stats --no-stream
# Anotar memoria de producer, consumer, rabbitmq
```

2. **Ejecutar carga sostenida (50 mensajes)**
```bash
# Usar script similar a Prueba 7 pero con 50 mensajes
```

3. **Obtener uso final de memoria**
```bash
docker stats --no-stream
# Comparar con valores iniciales
```

4. **Verificar que no creció significativamente**
```bash
# Memoria no debe aumentar más del 20% después de procesar
```

### Criterios de Éxito
- ✅ Memoria se mantiene estable
- ✅ No hay fugas de memoria
- ✅ Aumento máximo: 20%

---

## Prueba 10: Recuperación Completa de Fallos

### Descripción
Simular un escenario de fallo completo y validar recuperación.

### Pasos

1. **Enviar 10 mensajes**
```bash
docker-compose exec producer bash
java -cp app.jar com.rabbitmq.solution.producer.ProducerApplication
# Opción 3, 10 mensajes
```

2. **Esperar a que se procesen 5**
```bash
docker-compose logs -f consumer
```

3. **Detener todos los servicios**
```bash
docker-compose down
```

4. **Esperar 30 segundos**
```bash
sleep 30
```

5. **Reiniciar servicios**
```bash
docker-compose up -d
docker-compose ps  # Verificar que están "Up"
```

6. **Verificar recuperación**
```bash
docker-compose logs -f consumer
# Debe procesar los 5 mensajes restantes
```

### Criterios de Éxito
- ✅ Servicios se reinician correctamente
- ✅ Se procesan todos los 10 mensajes
- ✅ No hay pérdida de datos
- ✅ Tasa de éxito: 100%

---

## Matriz de Resultados

| Prueba | Descripción | Esperado | Resultado | Observaciones |
|--------|---|---|---|---|
| 1 | Envío y recepción básica | ✅ 1/1 | | |
| 2 | Mensaje de 40 MB | ✅ 1/1 | | |
| 3 | Múltiples mensajes | ✅ 10/10 | | |
| 4 | Reinicio RabbitMQ | ✅ 5/5 | | |
| 5 | Reinicio Consumidor | ✅ 5/5 | | |
| 6 | Desconexión de red | ✅ Reconexión | | |
| 7 | Carga sostenida | ✅ 20/20 | | |
| 8 | Variación de tamaños | ✅ 5/5 | | |
| 9 | Monitoreo de memoria | ✅ Estable | | |
| 10 | Recuperación completa | ✅ 10/10 | | |

---

## Conclusión

Si todas las pruebas pasan con ✅, la solución está lista para producción y **garantiza**:

✅ **Sin pérdida de mensajes**
✅ **Integridad de datos validada**
✅ **Recuperación ante fallos**
✅ **Estabilidad de memoria**
✅ **Escalabilidad bajo carga**

---

## Notas Importantes

1. **Checksums**: Cada mensaje incluye SHA-256 para validar integridad
2. **Persistencia**: Los mensajes se almacenan en disco
3. **Confirmación**: Los mensajes se confirman (ACK) solo después de validar
4. **Recuperación**: Si falla el consumidor, los mensajes se reprocessan
5. **Tolerancia**: La solución tolera fallos de red y reinicio de servicios
