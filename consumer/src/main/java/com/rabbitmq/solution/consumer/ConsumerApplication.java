package com.rabbitmq.solution.consumer;

import com.google.gson.Gson;
import com.google.gson.JsonObject;
import com.rabbitmq.client.Channel;
import com.rabbitmq.client.Connection;
import com.rabbitmq.client.ConnectionFactory;
import com.rabbitmq.client.DeliverCallback;
import io.minio.GetObjectArgs;
import io.minio.GetObjectResponse;
import io.minio.MinioClient;

import java.io.ByteArrayOutputStream;
import java.io.FileWriter;
import java.io.IOException;
import java.io.InputStream;
import java.io.PrintWriter;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.nio.file.Paths;
import java.security.MessageDigest;
import java.security.NoSuchAlgorithmException;
import java.time.Instant;
import java.util.Set;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.TimeoutException;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicLong;

/**
 * Consumidor MinIO + RabbitMQ (Java 8).
 *
 * Flujo por mensaje:
 *   1. Recibe JSON de RabbitMQ: {messageId, filename, minioObject, checksum, sizeBytes, timestamp}
 *   2. Descarga el objeto de MinIO
 *   3. Calcula SHA-256 del contenido descargado
 *   4. Compara con el checksum recibido
 *   5. Guarda en OUTPUT_DIR si es valido
 *   6. Registra resultado en report_consumer.csv
 *
 * Soporta procesamiento paralelo mediante prefetch + pool de hilos (CONSUMER_THREADS).
 */
public class ConsumerApplication {

    private static final String QUEUE_NAME    = "QPDF";
    private static final String EXCHANGE_NAME = "XPDF";
    private static final String ROUTING_KEY   = "pdf";

    private static final String OUTPUT_DIR   = getenv("OUTPUT_DIR",   "W:/destino");
    private static final String REPORTS_DIR  = getenv("REPORTS_DIR",  "W:/reports");
    private static final String REPORT_FILE  = REPORTS_DIR + "/report_consumer.csv";

    private static final String MINIO_ENDPOINT   = getenv("MINIO_ENDPOINT",   "http://192.168.48.201:9000");
    private static final String MINIO_ACCESS_KEY = getenv("MINIO_ACCESS_KEY", "admin");
    private static final String MINIO_SECRET_KEY = getenv("MINIO_SECRET_KEY", "admin123");
    private static final String MINIO_BUCKET     = getenv("MINIO_BUCKET",     "pdf");

    private static final int PREFETCH_COUNT   = Integer.parseInt(getenv("CONSUMER_PREFETCH", "5"));
    private static final int CONSUMER_THREADS = Integer.parseInt(getenv("CONSUMER_THREADS",  "5"));

    // Contadores globales (acceso desde hilos del pool)
    private static final AtomicInteger received    = new AtomicInteger(0);
    private static final AtomicInteger validated   = new AtomicInteger(0);
    private static final AtomicInteger withErrors  = new AtomicInteger(0);
    private static final AtomicInteger duplicates  = new AtomicInteger(0);
    private static final AtomicLong    totalBytes  = new AtomicLong(0);

    private static final Set<String> seenIds = ConcurrentHashMap.newKeySet();
    private static PrintWriter reportWriter;

    // -------------------------------------------------------------------------

    public static void main(String[] args) throws Exception {
        if (args.length > 0 && "compare".equalsIgnoreCase(args[0])) {
            ReportComparator.main(new String[]{});
            return;
        }

        System.out.println("=== MinIO + RabbitMQ PDF Consumer (Java 8) ===");
        System.out.println("Recibe mensajes de RabbitMQ, descarga de MinIO y valida integridad");
        System.out.println();

        new ConsumerApplication().startConsuming();
    }

    private void startConsuming() throws Exception {
        Files.createDirectories(Paths.get(OUTPUT_DIR));
        Files.createDirectories(Paths.get(REPORTS_DIR));

        initReport();

        final MinioClient minioClient = buildMinioClient();
        final Connection  connection  = buildRabbitConnection();
        final Channel     channel     = connection.createChannel();
        final Gson        gson        = new Gson();

        // Declarar topologia (idempotente)
        channel.exchangeDeclare(EXCHANGE_NAME, "direct", true, false, null);
        channel.queueDeclare(QUEUE_NAME, true, false, false, null);
        channel.queueBind(QUEUE_NAME, EXCHANGE_NAME, ROUTING_KEY);
        System.out.println("+ Topologia declarada: queue=" + QUEUE_NAME);

        // Prefetch: cuantos mensajes sin ACK puede haber al mismo tiempo
        channel.basicQos(PREFETCH_COUNT);

        final ExecutorService pool = Executors.newFixedThreadPool(CONSUMER_THREADS);
        System.out.println("+ Prefetch=" + PREFETCH_COUNT + ", hilos=" + CONSUMER_THREADS);
        System.out.println();
        System.out.println("Esperando mensajes... (Ctrl+C para salir)");
        System.out.println();

        Runtime.getRuntime().addShutdownHook(new Thread() {
            @Override
            public void run() {
                System.out.println("\nCerrando consumidor...");
                pool.shutdown();
                closeReport();
                printStats();
                try { connection.close(); } catch (IOException ignored) { }
            }
        });

        DeliverCallback deliverCallback = new DeliverCallback() {
            @Override
            public void handle(String consumerTag, final com.rabbitmq.client.Delivery delivery) {
                pool.submit(new Runnable() {
                    @Override
                    public void run() {
                        long tag = delivery.getEnvelope().getDeliveryTag();
                        try {
                            processMessage(delivery, channel, minioClient, gson);
                        } catch (Exception e) {
                            System.err.println("[ERROR] Procesando mensaje: " + e.getMessage());
                            try { channel.basicNack(tag, false, true); } catch (IOException ignored) { }
                        }
                    }
                });
            }
        };

        channel.basicConsume(QUEUE_NAME, false, deliverCallback, consumerTag -> { });

        // Mantener activo el hilo principal
        try {
            Thread.currentThread().join();
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
        }
    }

    // -------------------------------------------------------------------------
    // Procesamiento de un mensaje
    // -------------------------------------------------------------------------

    private void processMessage(com.rabbitmq.client.Delivery delivery,
                                Channel channel,
                                MinioClient minioClient,
                                Gson gson) throws Exception {

        long   tag  = delivery.getEnvelope().getDeliveryTag();
        String json = new String(delivery.getBody(), StandardCharsets.UTF_8);

        // Parsear JSON del mensaje
        JsonObject msg        = gson.fromJson(json, JsonObject.class);
        String messageId      = msg.get("messageId").getAsString();
        String filename       = msg.get("filename").getAsString();
        String minioObject    = msg.get("minioObject").getAsString();
        String expectedHash   = msg.get("checksum").getAsString();
        long   expectedSize   = msg.get("sizeBytes").getAsLong();
        String timestamp      = Instant.now().toString();

        // Deteccion de duplicados
        if (!seenIds.add(messageId)) {
            duplicates.incrementAndGet();
            System.out.println("[DUPLICATE] id=" + messageId + " | " + filename);
            writeReport(messageId, filename, expectedHash, "", "DUPLICATE", "", timestamp);
            channel.basicAck(tag, false);
            return;
        }

        // Descargar de MinIO
        byte[] pdfBytes = downloadFromMinio(minioClient, minioObject);
        totalBytes.addAndGet(pdfBytes.length);

        // Calcular checksum del contenido descargado
        String actualHash = sha256Hex(pdfBytes);
        boolean hashOk    = expectedHash.equals(actualHash);
        boolean sizeOk    = pdfBytes.length == expectedSize;

        received.incrementAndGet();

        String status;
        String savedPath = "";

        if (hashOk && sizeOk) {
            // Guardar archivo en disco
            Path out = Paths.get(OUTPUT_DIR, filename);
            Files.write(out, pdfBytes);
            savedPath = out.toString();
            status    = "VALID";
            validated.incrementAndGet();

            System.out.println("[VALID]  " + filename
                    + " | " + String.format("%.2f", pdfBytes.length / 1048576.0) + " MB"
                    + " | " + actualHash.substring(0, 16) + "...");

            channel.basicAck(tag, false);

        } else {
            status = hashOk ? "SIZE_MISMATCH" : "CHECKSUM_MISMATCH";
            withErrors.incrementAndGet();

            System.err.println("[" + status + "] " + filename);
            System.err.println("  Hash esperado : " + expectedHash);
            System.err.println("  Hash calculado: " + actualHash);
            System.err.println("  Tam esperado  : " + expectedSize + " bytes");
            System.err.println("  Tam calculado : " + pdfBytes.length + " bytes");

            channel.basicNack(tag, false, false);
        }

        writeReport(messageId, filename, expectedHash, actualHash, status, savedPath, timestamp);

        int total = received.get();
        if (total > 0 && total % 10 == 0) {
            System.out.println("--- Parcial: recibidos=" + total
                    + " validados=" + validated.get()
                    + " errores=" + withErrors.get() + " ---");
        }
    }

    // -------------------------------------------------------------------------
    // Utilidades
    // -------------------------------------------------------------------------

    private byte[] downloadFromMinio(MinioClient client, String objectKey) throws Exception {
        GetObjectResponse response = client.getObject(
                GetObjectArgs.builder()
                        .bucket(MINIO_BUCKET)
                        .object(objectKey)
                        .build()
        );
        try {
            return readAllBytes(response);
        } finally {
            response.close();
        }
    }

    private byte[] readAllBytes(InputStream is) throws IOException {
        ByteArrayOutputStream buf = new ByteArrayOutputStream();
        byte[] chunk = new byte[8192];
        int n;
        while ((n = is.read(chunk)) != -1) {
            buf.write(chunk, 0, n);
        }
        return buf.toByteArray();
    }

    private String sha256Hex(byte[] data) throws NoSuchAlgorithmException {
        byte[] hash = MessageDigest.getInstance("SHA-256").digest(data);
        StringBuilder sb = new StringBuilder(64);
        for (byte b : hash) {
            sb.append(String.format("%02x", b));
        }
        return sb.toString();
    }

    private MinioClient buildMinioClient() {
        System.out.println("Conectando a MinIO: " + MINIO_ENDPOINT);
        MinioClient c = MinioClient.builder()
                .endpoint(MINIO_ENDPOINT)
                .credentials(MINIO_ACCESS_KEY, MINIO_SECRET_KEY)
                .build();
        System.out.println("+ MinIO configurado");
        return c;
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

    private static void initReport() throws IOException {
        reportWriter = new PrintWriter(new FileWriter(REPORT_FILE, false));
        reportWriter.println("messageId,filename,expectedChecksum,actualChecksum,status,savedPath,timestamp");
        reportWriter.flush();
        System.out.println("+ Reporte consumidor: " + REPORT_FILE);
    }

    private static synchronized void writeReport(String messageId, String filename,
            String expected, String actual, String status, String savedPath, String timestamp) {
        if (reportWriter != null) {
            reportWriter.printf("%s,%s,%s,%s,%s,%s,%s%n",
                    messageId, filename, expected, actual, status, savedPath, timestamp);
            reportWriter.flush();
        }
    }

    private static void closeReport() {
        if (reportWriter != null) {
            reportWriter.close();
            System.out.println("+ Reporte guardado: " + REPORT_FILE);
        }
    }

    private static void printStats() {
        System.out.println();
        System.out.println("=== Estadisticas del Consumidor ===");
        System.out.println("Recibidos (unicos)  : " + received.get());
        System.out.println("Validados           : " + validated.get());
        System.out.println("Errores integridad  : " + withErrors.get());
        System.out.println("Duplicados          : " + duplicates.get());
        System.out.printf( "Total datos recib.  : %.2f MB%n", totalBytes.get() / 1048576.0);
        if (received.get() > 0) {
            System.out.printf("Tasa de exito       : %.2f%%%n",
                    (double) validated.get() / received.get() * 100.0);
        }
    }

    private static String getenv(String key, String defaultValue) {
        String v = System.getenv(key);
        return (v != null && !v.isEmpty()) ? v : defaultValue;
    }
}
