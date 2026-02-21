package com.rabbitmq.solution.consumer;

import com.rabbitmq.client.Channel;
import com.rabbitmq.client.Connection;
import com.rabbitmq.client.ConnectionFactory;
import com.rabbitmq.client.DeliverCallback;

import java.io.FileWriter;
import java.io.IOException;
import java.io.PrintWriter;
import java.nio.file.Files;
import java.nio.file.Path;
import java.nio.file.Paths;
import java.security.MessageDigest;
import java.security.NoSuchAlgorithmException;
import java.time.Instant;
import java.util.HashMap;
import java.util.HexFormat;
import java.util.Map;
import java.util.Set;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.TimeoutException;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicLong;

/**
 * Aplicación consumidora de mensajes PDF de RabbitMQ.
 * Recibe mensajes binarios con metadatos en headers,
 * valida integridad mediante checksum SHA-256,
 * guarda en filesystem y genera reporte CSV.
 */
public class ConsumerApplication {

    private static final String QUEUE_NAME = "pdf_queue";
    private static final String EXCHANGE_NAME = "pdf_exchange";
    private static final String ROUTING_KEY = "pdf.files";

    private static final String OUTPUT_DIR = System.getenv().getOrDefault("OUTPUT_DIR", "/data/output");
    private static final String REPORTS_DIR = System.getenv().getOrDefault("REPORTS_DIR", "/data/reports");
    /** Cuántos mensajes puede procesar en paralelo (prefetch). 1 = uno a uno. */
    private static final int PREFETCH_COUNT = Integer.parseInt(
            System.getenv().getOrDefault("CONSUMER_PREFETCH", "1"));
    private static final String REPORT_FILE = REPORTS_DIR + "/report_consumer.csv";

    private static final AtomicInteger messagesReceived = new AtomicInteger(0);
    private static final AtomicInteger messagesValidated = new AtomicInteger(0);
    private static final AtomicInteger messagesWithErrors = new AtomicInteger(0);
    private static final AtomicInteger duplicatesDetected = new AtomicInteger(0);
    private static final AtomicLong totalBytesReceived = new AtomicLong(0);

    /** IDs de mensajes ya procesados - para detectar duplicados */
    private static final Set<String> processedMessageIds = ConcurrentHashMap.newKeySet();
    
    private static PrintWriter reportWriter;

    public static void main(String[] args) {
        // Si el primer argumento es "compare", ejecutar el comparador de reportes
        if (args.length > 0 && "compare".equalsIgnoreCase(args[0])) {
            ReportComparator.main(new String[]{});
            return;
        }

        System.out.println("=== RabbitMQ PDF Consumer (Java 21) ===");
        System.out.println("Consumidor de mensajes binarios con validación de integridad\n");

        try {
            ConsumerApplication consumer = new ConsumerApplication();
            consumer.startConsuming();
        } catch (Exception e) {
            System.err.println("Error en la aplicación consumidora: " + e.getMessage());
            e.printStackTrace();
        }
    }

    private void startConsuming() throws IOException, TimeoutException {
        // Crear directorios necesarios
        Files.createDirectories(Paths.get(OUTPUT_DIR));
        Files.createDirectories(Paths.get(REPORTS_DIR));

        // Inicializar reporte
        initReport();

        Connection connection = createConnection();
        System.out.println("✓ Conectado a RabbitMQ\n");

        try (Channel channel = connection.createChannel()) {
            declareQueue(channel);

            // Configurar prefetch: cuántos mensajes puede tener sin ACK (procesamiento en paralelo)
            channel.basicQos(PREFETCH_COUNT);

            System.out.println("Esperando mensajes PDF... (Ctrl+C para salir)\n");

            DeliverCallback deliverCallback = (consumerTag, delivery) -> {
                try {
                    processMessage(delivery, channel);
                } catch (Exception e) {
                    System.err.println("✗ Error procesando mensaje: " + e.getMessage());
                    e.printStackTrace();
                    channel.basicNack(delivery.getEnvelope().getDeliveryTag(), false, true);
                }
            };

            channel.basicConsume(QUEUE_NAME, false, deliverCallback, consumerTag -> {});

            // Mantener el consumidor activo
            Runtime.getRuntime().addShutdownHook(new Thread(() -> {
                System.out.println("\n\n=== Estadísticas Finales ===");
                printStatistics();
                closeReport();
            }));

            // Bloquear el thread principal
            Thread.currentThread().join();

        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
            System.out.println("Consumidor interrumpido");
        } finally {
            if (connection != null && connection.isOpen()) {
                connection.close();
                System.out.println("✓ Conexión cerrada");
            }
        }
    }

    private void processMessage(com.rabbitmq.client.Delivery delivery, Channel channel)
            throws IOException, NoSuchAlgorithmException {

        // Extraer headers
        Map<String, Object> headers = delivery.getProperties().getHeaders();
        if (headers == null) {
            headers = new HashMap<>();
        }

        String messageId = getHeader(headers, "messageId", "unknown");
        String filename = getHeader(headers, "filename", "unknown.pdf");
        String expectedChecksum = getHeader(headers, "checksum", "");
        long expectedSize = getHeaderLong(headers, "sizeBytes", 0);
        String producerTimestamp = getHeader(headers, "timestamp", "");

        // El cuerpo del mensaje es el PDF binario directamente
        byte[] pdfBytes = delivery.getBody();
        String timestamp = Instant.now().toString();
        String actualChecksum = calculateChecksum(pdfBytes);
        String status;
        String savedPath = "";

        // Detección de duplicados por messageId
        if (!processedMessageIds.add(messageId)) {
            duplicatesDetected.incrementAndGet();
            System.out.println("⚠️ DUPLICADO - ID ya procesado: " + messageId);
            writeReportEntry(messageId, filename, expectedChecksum, actualChecksum, 
                    "DUPLICATE", "", timestamp);
            channel.basicAck(delivery.getEnvelope().getDeliveryTag(), false);
            return;
        }

        // Validar integridad
        boolean checksumMatch = expectedChecksum.equals(actualChecksum);
        boolean sizeMatch = pdfBytes.length == expectedSize;

        messagesReceived.incrementAndGet();
        totalBytesReceived.addAndGet(pdfBytes.length);

        if (checksumMatch && sizeMatch) {
            // Guardar archivo en filesystem
            Path outputPath = Paths.get(OUTPUT_DIR, filename);
            Files.write(outputPath, pdfBytes);
            savedPath = outputPath.toString();

            status = "VALID";
            messagesValidated.incrementAndGet();

            System.out.println("✓ Recibido y validado: " + filename);
            System.out.println("  - ID: " + messageId);
            System.out.println("  - Tamaño: " + (pdfBytes.length / (1024 * 1024)) + " MB");
            System.out.println("  - Checksum: " + actualChecksum.substring(0, 16) + "...");
            System.out.println("  - Guardado en: " + savedPath);

            channel.basicAck(delivery.getEnvelope().getDeliveryTag(), false);

        } else {
            status = checksumMatch ? "SIZE_MISMATCH" : "CHECKSUM_MISMATCH";
            messagesWithErrors.incrementAndGet();

            System.out.println("✗ INTEGRIDAD COMPROMETIDA: " + filename);
            System.out.println("  - ID: " + messageId);
            System.out.println("  - Checksum esperado: " + expectedChecksum);
            System.out.println("  - Checksum actual:   " + actualChecksum);
            System.out.println("  - Tamaño esperado: " + expectedSize + " bytes");
            System.out.println("  - Tamaño actual:   " + pdfBytes.length + " bytes");

            channel.basicNack(delivery.getEnvelope().getDeliveryTag(), false, false);
        }

        // Registrar en reporte
        writeReportEntry(messageId, filename, expectedChecksum, actualChecksum, 
                status, savedPath, timestamp);

        // Mostrar estadísticas cada 10 mensajes
        if (messagesReceived.get() % 10 == 0) {
            System.out.println("\n--- Estadísticas Parciales ---");
            printStatistics();
            System.out.println();
        }
    }

    /**
     * Extrae un header como String.
     */
    private String getHeader(Map<String, Object> headers, String key, String defaultValue) {
        Object value = headers.get(key);
        if (value == null) {
            return defaultValue;
        }
        // RabbitMQ puede devolver LongString en lugar de String
        return value.toString();
    }

    /**
     * Extrae un header como long.
     */
    private long getHeaderLong(Map<String, Object> headers, String key, long defaultValue) {
        Object value = headers.get(key);
        if (value == null) {
            return defaultValue;
        }
        if (value instanceof Number) {
            return ((Number) value).longValue();
        }
        try {
            return Long.parseLong(value.toString());
        } catch (NumberFormatException e) {
            return defaultValue;
        }
    }

    /**
     * Inicializa el archivo de reporte CSV.
     */
    private void initReport() throws IOException {
        Path reportPath = Paths.get(REPORT_FILE);
        reportWriter = new PrintWriter(new FileWriter(reportPath.toFile(), false));
        reportWriter.println("messageId,filename,expectedChecksum,actualChecksum,status,savedPath,timestamp");
        reportWriter.flush();
        System.out.println("✓ Reporte inicializado: " + REPORT_FILE + "\n");
    }

    /**
     * Escribe una entrada en el reporte CSV.
     */
    private synchronized void writeReportEntry(String messageId, String filename,
            String expectedChecksum, String actualChecksum, String status, 
            String savedPath, String timestamp) {
        if (reportWriter != null) {
            reportWriter.printf("%s,%s,%s,%s,%s,%s,%s%n",
                    messageId, filename, expectedChecksum, actualChecksum, 
                    status, savedPath, timestamp);
            reportWriter.flush();
        }
    }

    /**
     * Cierra el archivo de reporte.
     */
    private static void closeReport() {
        if (reportWriter != null) {
            reportWriter.close();
            System.out.println("✓ Reporte guardado: " + REPORT_FILE);
        }
    }

    private Connection createConnection() throws IOException, TimeoutException {
        ConnectionFactory factory = new ConnectionFactory();
        factory.setHost(System.getenv().getOrDefault("RABBITMQ_HOST", "localhost"));
        factory.setPort(Integer.parseInt(System.getenv().getOrDefault("RABBITMQ_PORT", "5672")));
        factory.setUsername(System.getenv().getOrDefault("RABBITMQ_USER", "admin"));
        factory.setPassword(System.getenv().getOrDefault("RABBITMQ_PASSWORD", "admin123"));
        factory.setVirtualHost("/");

        factory.setChannelRpcTimeout(60000);
        factory.setConnectionTimeout(60000);

        // Habilitar reconexión automática
        factory.setAutomaticRecoveryEnabled(true);
        factory.setNetworkRecoveryInterval(5000);

        // Reintentar conexión con backoff
        int maxRetries = 10;
        int retryDelayMs = 3000;

        for (int i = 1; i <= maxRetries; i++) {
            try {
                return factory.newConnection();
            } catch (IOException | TimeoutException e) {
                if (i == maxRetries) {
                    throw e;
                }
                System.out.println("⏳ Esperando RabbitMQ... intento " + i + "/" + maxRetries);
                try {
                    Thread.sleep(retryDelayMs);
                } catch (InterruptedException ie) {
                    Thread.currentThread().interrupt();
                    throw new IOException("Conexión interrumpida", ie);
                }
            }
        }
        throw new IOException("No se pudo conectar después de " + maxRetries + " intentos");
    }

    private void declareQueue(Channel channel) throws IOException {
        // Declarar exchange
        channel.exchangeDeclare(EXCHANGE_NAME, "direct", true, false, null);

        // Declarar cola como lazy (mensajes van a disco rápidamente)
        Map<String, Object> args = new HashMap<>();
        args.put("x-queue-mode", "lazy");
        channel.queueDeclare(QUEUE_NAME, true, false, false, args);

        // Vincular cola a exchange
        channel.queueBind(QUEUE_NAME, EXCHANGE_NAME, ROUTING_KEY);

        System.out.println("✓ Cola declarada: " + QUEUE_NAME + " (modo lazy)");
    }

    private String calculateChecksum(byte[] data) throws NoSuchAlgorithmException {
        MessageDigest digest = MessageDigest.getInstance("SHA-256");
        byte[] hash = digest.digest(data);
        return HexFormat.of().formatHex(hash);
    }

    private static void printStatistics() {
        System.out.println("Mensajes recibidos (únicos): " + messagesReceived.get());
        System.out.println("Mensajes validados: " + messagesValidated.get());
        System.out.println("Mensajes con error: " + messagesWithErrors.get());
        System.out.println("Duplicados detectados: " + duplicatesDetected.get());
        System.out.println("Total de datos recibidos: " + (totalBytesReceived.get() / (1024 * 1024)) + " MB");

        if (messagesReceived.get() > 0) {
            double successRate = (double) messagesValidated.get() / messagesReceived.get() * 100;
            System.out.println("Tasa de éxito: " + String.format("%.2f%%", successRate));
        }
        if (messagesWithErrors.get() > 0) {
            System.out.println("⚠️ Hay errores de integridad - revisar reporte");
        } else if (messagesReceived.get() > 0) {
            System.out.println("✓ Todos los mensajes validados correctamente");
        }
    }
}
