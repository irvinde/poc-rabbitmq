package com.rabbitmq.solution.producer;

import com.google.gson.Gson;
import com.rabbitmq.client.AMQP;
import com.rabbitmq.client.Channel;
import com.rabbitmq.client.Connection;
import com.rabbitmq.client.ConnectionFactory;
import io.minio.BucketExistsArgs;
import io.minio.MakeBucketArgs;
import io.minio.MinioClient;
import io.minio.PutObjectArgs;

import java.io.ByteArrayInputStream;
import java.io.FileWriter;
import java.io.IOException;
import java.io.InputStream;
import java.io.PrintWriter;
import java.nio.charset.StandardCharsets;
import java.nio.file.DirectoryStream;
import java.nio.file.Files;
import java.nio.file.Path;
import java.nio.file.Paths;
import java.nio.file.StandardCopyOption;
import java.security.MessageDigest;
import java.security.NoSuchAlgorithmException;
import java.time.Instant;
import java.util.Arrays;
import java.util.Date;
import java.util.LinkedHashMap;
import java.util.Map;
import java.util.Set;
import java.util.UUID;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.ScheduledExecutorService;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.TimeoutException;
import java.util.concurrent.atomic.AtomicInteger;

/**
 * Productor MinIO + RabbitMQ (Java 8).
 *
 * Flujo por archivo:
 *   1. Detecta PDF en INCOMING_DIR
 *   2. Calcula SHA-256
 *   3. Sube el archivo a MinIO
 *   4. Publica en RabbitMQ un JSON con: messageId, filename, minioObject, checksum, sizeBytes, timestamp
 *   5. Mueve el archivo a PROCESSED_DIR
 *   6. Registra en report_producer.csv
 *
 * Soporta procesamiento paralelo mediante un pool de hilos (PRODUCER_THREADS).
 */
public class ProducerApplication {

    private static final String QUEUE_NAME    = "QPDF";
    private static final String EXCHANGE_NAME = "XPDF";
    private static final String ROUTING_KEY   = "pdf";

    private static final String INCOMING_DIR  = getenv("INCOMING_DIR",  "W:/origen");
    private static final String PROCESSED_DIR = getenv("PROCESSED_DIR", "W:/procesados");
    private static final String REPORTS_DIR   = getenv("REPORTS_DIR",   "W:/reports");
    private static final String REPORT_FILE   = REPORTS_DIR + "/report_producer.csv";

    private static final String MINIO_ENDPOINT   = getenv("MINIO_ENDPOINT",   "http://192.168.48.201:9000");
    private static final String MINIO_ACCESS_KEY = getenv("MINIO_ACCESS_KEY", "admin");
    private static final String MINIO_SECRET_KEY = getenv("MINIO_SECRET_KEY", "admin123");
    private static final String MINIO_BUCKET     = getenv("MINIO_BUCKET",     "pdf");

    private static final int THREAD_POOL_SIZE      = Integer.parseInt(getenv("PRODUCER_THREADS", "4"));
    private static final int FILE_STABLE_MS        = 200;
    private static final int POLL_INTERVAL_SECONDS = Integer.parseInt(getenv("POLL_INTERVAL", "2"));

    private final Set<String>   processedFiles = ConcurrentHashMap.newKeySet();
    private final AtomicInteger sentCount      = new AtomicInteger(0);
    private final AtomicInteger errorCount     = new AtomicInteger(0);
    private final Gson          gson           = new Gson();

    private PrintWriter              reportWriter;
    private MinioClient              minioClient;
    private Connection               rabbitConnection;
    private ExecutorService          executor;
    private ScheduledExecutorService scheduler;

    // -------------------------------------------------------------------------

    public static void main(String[] args) throws Exception {
        if (args.length > 0 && "generate".equalsIgnoreCase(args[0])) {
            PdfGenerator.main(Arrays.copyOfRange(args, 1, args.length));
            return;
        }

        System.out.println("=== MinIO + RabbitMQ PDF Producer (Java 8) ===");
        System.out.println("Sube PDFs a MinIO y envia URL+hash a RabbitMQ");
        System.out.println();

        new ProducerApplication().start();
    }

    public void start() throws Exception {
        Files.createDirectories(Paths.get(INCOMING_DIR));
        Files.createDirectories(Paths.get(PROCESSED_DIR));
        Files.createDirectories(Paths.get(REPORTS_DIR));

        initReport();

        minioClient      = buildMinioClient();
        ensureBucket();
        rabbitConnection = buildRabbitConnection();
        executor         = Executors.newFixedThreadPool(THREAD_POOL_SIZE);

        // Declarar exchange y cola una sola vez (idempotente)
        declareTopology();

        System.out.println("+ Hilos de procesamiento: " + THREAD_POOL_SIZE);
        System.out.println();

        Runtime.getRuntime().addShutdownHook(new Thread() {
            @Override
            public void run() {
                System.out.println("\nCerrando productor...");
                if (scheduler != null) {
                    scheduler.shutdownNow();
                }
                executor.shutdown();
                try {
                    executor.awaitTermination(30, TimeUnit.SECONDS);
                } catch (InterruptedException e) {
                    Thread.currentThread().interrupt();
                }
                closeReport();
                printStats();
                try {
                    if (rabbitConnection != null && rabbitConnection.isOpen()) {
                        rabbitConnection.close();
                    }
                } catch (IOException ignored) { }
            }
        });

        // Escaneo inicial + polling periodico (reemplaza WatchService, mas confiable en Windows)
        startPolling();
    }

    // -------------------------------------------------------------------------
    // Monitoreo de directorio
    // -------------------------------------------------------------------------

    private void startPolling() {
        System.out.println("--- Polling cada " + POLL_INTERVAL_SECONDS + "s en " + INCOMING_DIR + " ---");
        System.out.println("--- Esperando archivos PDF (Ctrl+C para salir) ---");
        System.out.println();

        // Escaneo inicial inmediato (delay=0) + repeticion cada N segundos
        scheduler = Executors.newSingleThreadScheduledExecutor();
        scheduler.scheduleWithFixedDelay(new Runnable() {
            @Override
            public void run() {
                scanDirectory();
            }
        }, 0, POLL_INTERVAL_SECONDS, TimeUnit.SECONDS);

        // Mantener vivo el hilo principal (el scheduler corre en background)
        try {
            Thread.currentThread().join();
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
        }
    }

    private void scanDirectory() {
        try (DirectoryStream<Path> stream = Files.newDirectoryStream(Paths.get(INCOMING_DIR), "*.pdf")) {
            for (Path file : stream) {
                if (isComplete(file)) {
                    submit(file);
                }
            }
        } catch (IOException e) {
            System.err.println("Error escaneando directorio: " + e.getMessage());
        }
    }

    private boolean isComplete(Path file) {
        try {
            if (!Files.exists(file) || !Files.isRegularFile(file)) return false;
            if (file.toString().endsWith(".tmp"))                    return false;
            if (processedFiles.contains(file.getFileName().toString())) return false;

            long s1 = Files.size(file);
            if (s1 == 0) return false;

            Thread.sleep(FILE_STABLE_MS);
            if (!Files.exists(file)) return false;

            return s1 == Files.size(file);
        } catch (IOException | InterruptedException e) {
            return false;
        }
    }

    private void submit(Path file) {
        final String name = file.getFileName().toString();
        if (!processedFiles.add(name)) return;

        executor.submit(new Runnable() {
            @Override
            public void run() {
                processFile(file, name);
            }
        });
    }

    // -------------------------------------------------------------------------
    // Procesamiento de un archivo
    // -------------------------------------------------------------------------

    private void processFile(Path file, String filename) {
        String messageId = UUID.randomUUID().toString();
        String timestamp = Instant.now().toString();
        String status    = "ERROR";
        String checksum  = "";
        long   sizeBytes = 0;
        String producer = "PRODUCTOR1";

        Channel channel = null;
        try {
            // 1. Leer bytes del archivo
            byte[] pdfBytes = Files.readAllBytes(file);
            sizeBytes = pdfBytes.length;

            // 2. Calcular SHA-256
            checksum = sha256Hex(pdfBytes);

            // 3. Subir a MinIO (sobreescribe si ya existe, permitiendo retransmision)
            InputStream stream = new ByteArrayInputStream(pdfBytes);
            minioClient.putObject(
                    PutObjectArgs.builder()
                            .bucket(MINIO_BUCKET)
                            .object(filename)
                            .stream(stream, sizeBytes, -1)
                            .contentType("application/pdf")
                            .build()
            );

            // 4. Construir mensaje JSON
            Map<String, Object> msg = new LinkedHashMap<String, Object>();
            msg.put("messageId",   messageId);
            msg.put("filename",    filename);
            msg.put("minioObject", filename);
            msg.put("checksum",    checksum);
            msg.put("sizeBytes",   sizeBytes);
            msg.put("timestamp",   timestamp);
            msg.put("producer",   producer);

            byte[] body = gson.toJson(msg).getBytes(StandardCharsets.UTF_8);

            // 5. Publicar en RabbitMQ (canal propio por hilo)
            channel = rabbitConnection.createChannel();
            AMQP.BasicProperties props = new AMQP.BasicProperties.Builder()
                    .contentType("application/json")
                    .deliveryMode(2)
                    .messageId(messageId)
                    .timestamp(new Date())
                    .build();
            channel.basicPublish(EXCHANGE_NAME, ROUTING_KEY, props, body);

            // 6. Mover a procesados
            Files.move(file, Paths.get(PROCESSED_DIR, filename), StandardCopyOption.REPLACE_EXISTING);

            status = "SENT";
            sentCount.incrementAndGet();

            System.out.println("[SENT] " + filename
                    + " | " + String.format("%.2f", sizeBytes / 1048576.0) + " MB"
                    + " | " + checksum.substring(0, 16) + "..."
                    + " | id=" + messageId);

        } catch (Exception e) {
            errorCount.incrementAndGet();
            System.err.println("[ERROR] " + filename + ": " + e.getMessage());
        } finally {
            if (channel != null) {
                try { channel.close(); } catch (Exception ignored) { }
            }
        }

        writeReport(messageId, filename, checksum, sizeBytes, timestamp, status);
    }

    // -------------------------------------------------------------------------
    // Infraestructura RabbitMQ / MinIO
    // -------------------------------------------------------------------------

    private MinioClient buildMinioClient() {
        System.out.println("Conectando a MinIO: " + MINIO_ENDPOINT);
        return MinioClient.builder()
                .endpoint(MINIO_ENDPOINT)
                .credentials(MINIO_ACCESS_KEY, MINIO_SECRET_KEY)
                .build();
    }

    private void ensureBucket() throws Exception {
        boolean exists = minioClient.bucketExists(
                BucketExistsArgs.builder().bucket(MINIO_BUCKET).build());
        if (!exists) {
            minioClient.makeBucket(MakeBucketArgs.builder().bucket(MINIO_BUCKET).build());
            System.out.println("+ Bucket creado: " + MINIO_BUCKET);
        } else {
            System.out.println("+ Bucket OK: " + MINIO_BUCKET);
        }
    }

    private Connection buildRabbitConnection() throws IOException, TimeoutException {
        ConnectionFactory f = new ConnectionFactory();
        f.setHost(getenv("RABBITMQ_HOST", "192.168.48.201"));
        f.setPort(Integer.parseInt(getenv("RABBITMQ_PORT", "5672")));
        f.setUsername(getenv("RABBITMQ_USER", "admin"));
        f.setPassword(getenv("RABBITMQ_PASSWORD", "admin123"));
        f.setAutomaticRecoveryEnabled(true);
        f.setNetworkRecoveryInterval(5000);

        System.out.println("Conectando a RabbitMQ: " + f.getHost() + ":" + f.getPort());
        for (int i = 1; i <= 10; i++) {
            try {
                Connection c = f.newConnection();
                System.out.println("+ RabbitMQ conectado");
                return c;
            } catch (IOException | TimeoutException e) {
                if (i == 10) throw e;
                System.out.println("  Reintento " + i + "/10...");
                try { Thread.sleep(3000); } catch (InterruptedException ie) {
                    Thread.currentThread().interrupt();
                }
            }
        }
        throw new IOException("No se pudo conectar a RabbitMQ");
    }

    private void declareTopology() throws IOException {
        Channel ch = rabbitConnection.createChannel();
        try {
            ch.exchangeDeclare(EXCHANGE_NAME, "direct", true, false, null);
            ch.queueDeclare(QUEUE_NAME, true, false, false, null);
            ch.queueBind(QUEUE_NAME, EXCHANGE_NAME, ROUTING_KEY);
            System.out.println("+ Topologia declarada: exchange=" + EXCHANGE_NAME
                    + ", queue=" + QUEUE_NAME);
        } finally {
            try { ch.close(); } catch (Exception ignored) { }
        }
    }

    // -------------------------------------------------------------------------
    // Utilidades
    // -------------------------------------------------------------------------

    private String sha256Hex(byte[] data) throws NoSuchAlgorithmException {
        byte[] hash = MessageDigest.getInstance("SHA-256").digest(data);
        StringBuilder sb = new StringBuilder(64);
        for (byte b : hash) {
            sb.append(String.format("%02x", b));
        }
        return sb.toString();
    }

    private void initReport() throws IOException {
        reportWriter = new PrintWriter(new FileWriter(REPORT_FILE, false));
        reportWriter.println("messageId,filename,checksum,sizeBytes,timestamp,status");
        reportWriter.flush();
        System.out.println("+ Reporte productor: " + REPORT_FILE);
    }

    private synchronized void writeReport(String messageId, String filename,
            String checksum, long sizeBytes, String timestamp, String status) {
        if (reportWriter != null) {
            reportWriter.printf("%s,%s,%s,%d,%s,%s%n",
                    messageId, filename, checksum, sizeBytes, timestamp, status);
            reportWriter.flush();
        }
    }

    private void closeReport() {
        if (reportWriter != null) {
            reportWriter.close();
            System.out.println("+ Reporte guardado: " + REPORT_FILE);
        }
    }

    private void printStats() {
        System.out.println();
        System.out.println("=== Estadisticas del Productor ===");
        System.out.println("Archivos enviados : " + sentCount.get());
        System.out.println("Errores           : " + errorCount.get());
    }

    private static String getenv(String key, String defaultValue) {
        String v = System.getenv(key);
        return (v != null && !v.isEmpty()) ? v : defaultValue;
    }
}
