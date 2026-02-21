package com.rabbitmq.solution.producer;

import com.rabbitmq.client.AMQP;
import com.rabbitmq.client.Channel;
import com.rabbitmq.client.Connection;
import com.rabbitmq.client.ConnectionFactory;

import java.io.FileWriter;
import java.io.IOException;
import java.io.PrintWriter;
import java.nio.file.*;
import java.security.MessageDigest;
import java.security.NoSuchAlgorithmException;
import java.time.Instant;
import java.time.LocalDateTime;
import java.time.format.DateTimeFormatter;
import java.util.*;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.TimeoutException;
import java.util.concurrent.atomic.AtomicInteger;

/**
 * Aplicación productora de mensajes para RabbitMQ.
 * Monitorea una carpeta de entrada, detecta archivos PDF completos,
 * y los envía como mensajes binarios con metadatos en headers.
 * Genera un reporte CSV de todos los archivos enviados.
 */
public class ProducerApplication {

    private static final String QUEUE_NAME = "pdf_queue";
    private static final String EXCHANGE_NAME = "pdf_exchange";
    private static final String ROUTING_KEY = "pdf.files";

    private static final String INCOMING_DIR = System.getenv().getOrDefault("INCOMING_DIR", "/data/incoming");
    private static final String PROCESSED_DIR = System.getenv().getOrDefault("PROCESSED_DIR", "/data/processed");
    private static final String REPORTS_DIR = System.getenv().getOrDefault("REPORTS_DIR", "/data/reports");
    private static final String REPORT_FILE = REPORTS_DIR + "/report_producer.csv";

    private static final int FILE_STABLE_CHECK_MS = 100; // Tiempo para verificar que archivo está completo

    private final Set<String> processedFiles = ConcurrentHashMap.newKeySet();
    private final AtomicInteger sentCount = new AtomicInteger(0);
    private final AtomicInteger errorCount = new AtomicInteger(0);
    private PrintWriter reportWriter;

    public static void main(String[] args) {
        // Si el primer argumento es "generate", ejecutar el generador de PDFs
        if (args.length > 0 && "generate".equalsIgnoreCase(args[0])) {
            String[] generatorArgs = Arrays.copyOfRange(args, 1, args.length);
            PdfGenerator.main(generatorArgs);
            return;
        }

        System.out.println("=== RabbitMQ PDF Producer (Java 21) ===");
        System.out.println("Monitorea carpeta de entrada y envía PDFs como mensajes binarios\n");

        try {
            ProducerApplication producer = new ProducerApplication();
            producer.start();
        } catch (Exception e) {
            System.err.println("Error en la aplicación productora: " + e.getMessage());
            e.printStackTrace();
        }
    }

    public void start() throws IOException, TimeoutException {
        // Crear directorios necesarios
        Files.createDirectories(Paths.get(INCOMING_DIR));
        Files.createDirectories(Paths.get(PROCESSED_DIR));
        Files.createDirectories(Paths.get(REPORTS_DIR));

        // Inicializar reporte
        initReport();

        // Conectar a RabbitMQ
        Connection connection = createConnection();
        System.out.println("✓ Conectado a RabbitMQ\n");

        try (Channel channel = connection.createChannel()) {
            declareQueue(channel);

            // Procesar archivos existentes primero
            processExistingFiles(channel);

            // Iniciar monitoreo de nuevos archivos
            watchForNewFiles(channel);

        } finally {
            closeReport();
            if (connection != null && connection.isOpen()) {
                connection.close();
            }
            printFinalStatistics();
        }
    }

    /**
     * Procesa archivos PDF que ya existen en la carpeta de entrada.
     */
    private void processExistingFiles(Channel channel) throws IOException {
        System.out.println("--- Procesando archivos existentes ---");
        
        try (DirectoryStream<Path> stream = Files.newDirectoryStream(Paths.get(INCOMING_DIR), "*.pdf")) {
            for (Path file : stream) {
                if (isFileComplete(file)) {
                    processFile(file, channel);
                }
            }
        }
        
        System.out.println("--- Archivos existentes procesados ---\n");
    }

    /**
     * Monitorea la carpeta de entrada para detectar nuevos archivos.
     */
    private void watchForNewFiles(Channel channel) throws IOException {
        System.out.println("Monitoreando carpeta: " + INCOMING_DIR);
        System.out.println("Esperando nuevos archivos PDF... (Ctrl+C para salir)\n");

        try (WatchService watchService = FileSystems.getDefault().newWatchService()) {
            Path incomingPath = Paths.get(INCOMING_DIR);
            incomingPath.register(watchService, 
                StandardWatchEventKinds.ENTRY_CREATE,
                StandardWatchEventKinds.ENTRY_MODIFY);

            // Hook para cierre ordenado
            Runtime.getRuntime().addShutdownHook(new Thread(() -> {
                System.out.println("\n\nCerrando productor...");
            }));

            while (true) {
                WatchKey key;
                try {
                    key = watchService.take();
                } catch (InterruptedException e) {
                    Thread.currentThread().interrupt();
                    break;
                }

                for (WatchEvent<?> event : key.pollEvents()) {
                    WatchEvent.Kind<?> kind = event.kind();

                    if (kind == StandardWatchEventKinds.OVERFLOW) {
                        continue;
                    }

                    @SuppressWarnings("unchecked")
                    WatchEvent<Path> ev = (WatchEvent<Path>) event;
                    Path filename = ev.context();
                    Path fullPath = incomingPath.resolve(filename);

                    // Solo procesar archivos .pdf (no .tmp)
                    if (filename.toString().endsWith(".pdf")) {
                        // Esperar a que el archivo esté completo
                        if (isFileComplete(fullPath)) {
                            processFile(fullPath, channel);
                        }
                    }
                }

                boolean valid = key.reset();
                if (!valid) {
                    break;
                }
            }
        }
    }

    /**
     * Verifica si un archivo está completo (no está siendo escrito).
     * Compara el tamaño del archivo en dos momentos separados.
     */
    private boolean isFileComplete(Path file) {
        try {
            if (!Files.exists(file) || !Files.isRegularFile(file)) {
                return false;
            }

            // Verificar que no sea un archivo temporal
            if (file.toString().endsWith(".tmp")) {
                return false;
            }

            // Ya fue procesado?
            if (processedFiles.contains(file.getFileName().toString())) {
                return false;
            }

            long size1 = Files.size(file);
            if (size1 == 0) {
                return false;
            }

            // Esperar y verificar que el tamaño sea estable
            Thread.sleep(FILE_STABLE_CHECK_MS);
            
            if (!Files.exists(file)) {
                return false;
            }

            long size2 = Files.size(file);
            return size1 == size2;

        } catch (IOException | InterruptedException e) {
            return false;
        }
    }

    /**
     * Procesa un archivo PDF: lee, calcula checksum, envía a RabbitMQ.
     */
    private void processFile(Path file, Channel channel) {
        String filename = file.getFileName().toString();
        
        // Evitar procesar el mismo archivo dos veces
        if (!processedFiles.add(filename)) {
            return;
        }

        String messageId = UUID.randomUUID().toString();
        String timestamp = Instant.now().toString();
        String status = "ERROR";
        String checksum = "";
        long sizeBytes = 0;

        try {
            // Leer archivo completo
            byte[] pdfBytes = Files.readAllBytes(file);
            sizeBytes = pdfBytes.length;
            checksum = calculateChecksum(pdfBytes);

            // Crear headers con metadatos
            Map<String, Object> headers = new HashMap<>();
            headers.put("messageId", messageId);
            headers.put("filename", filename);
            headers.put("checksum", checksum);
            headers.put("sizeBytes", sizeBytes);
            headers.put("timestamp", timestamp);

            // Propiedades del mensaje
            AMQP.BasicProperties props = new AMQP.BasicProperties.Builder()
                    .contentType("application/pdf")
                    .headers(headers)
                    .deliveryMode(2) // Persistente
                    .messageId(messageId)
                    .timestamp(new Date())
                    .build();

            // Enviar mensaje binario (sin Base64)
            channel.basicPublish(EXCHANGE_NAME, ROUTING_KEY, props, pdfBytes);

            // Mover archivo a carpeta de procesados
            Path processedFile = Paths.get(PROCESSED_DIR, filename);
            Files.move(file, processedFile, StandardCopyOption.REPLACE_EXISTING);

            status = "SENT";
            sentCount.incrementAndGet();

            System.out.println("✓ Enviado: " + filename);
            System.out.println("  - ID: " + messageId);
            System.out.println("  - Tamaño: " + (sizeBytes / (1024 * 1024)) + " MB");
            System.out.println("  - Checksum: " + checksum.substring(0, 16) + "...");

        } catch (Exception e) {
            status = "ERROR";
            errorCount.incrementAndGet();
            System.err.println("✗ Error enviando " + filename + ": " + e.getMessage());
        }

        // Registrar en reporte
        writeReportEntry(messageId, filename, checksum, sizeBytes, timestamp, status);
    }

    /**
     * Inicializa el archivo de reporte CSV.
     */
    private void initReport() throws IOException {
        Path reportPath = Paths.get(REPORT_FILE);
        reportWriter = new PrintWriter(new FileWriter(reportPath.toFile(), false));
        reportWriter.println("messageId,filename,checksum,sizeBytes,timestamp,status");
        reportWriter.flush();
        System.out.println("✓ Reporte inicializado: " + REPORT_FILE + "\n");
    }

    /**
     * Escribe una entrada en el reporte CSV.
     */
    private synchronized void writeReportEntry(String messageId, String filename, 
            String checksum, long sizeBytes, String timestamp, String status) {
        if (reportWriter != null) {
            reportWriter.printf("%s,%s,%s,%d,%s,%s%n",
                    messageId, filename, checksum, sizeBytes, timestamp, status);
            reportWriter.flush();
        }
    }

    /**
     * Cierra el archivo de reporte.
     */
    private void closeReport() {
        if (reportWriter != null) {
            reportWriter.close();
            System.out.println("\n✓ Reporte guardado: " + REPORT_FILE);
        }
    }

    /**
     * Imprime estadísticas finales.
     */
    private void printFinalStatistics() {
        System.out.println("\n=== Estadísticas del Productor ===");
        System.out.println("Archivos enviados: " + sentCount.get());
        System.out.println("Errores: " + errorCount.get());
        System.out.println("Total procesados: " + processedFiles.size());
    }

    private Connection createConnection() throws IOException, TimeoutException {
        ConnectionFactory factory = new ConnectionFactory();
        factory.setHost(System.getenv().getOrDefault("RABBITMQ_HOST", "localhost"));
        factory.setPort(Integer.parseInt(System.getenv().getOrDefault("RABBITMQ_PORT", "5672")));
        factory.setUsername(System.getenv().getOrDefault("RABBITMQ_USER", "admin"));
        factory.setPassword(System.getenv().getOrDefault("RABBITMQ_PASSWORD", "admin123"));
        factory.setVirtualHost("/");

        // Configuración para mensajes grandes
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
}
