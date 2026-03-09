# IMPLEMENTACIÓN - Integración MinIO + RabbitMQ en suiteTransmisionRecepcion

---

## CONSUMIDOR

### 1. Visión General

Integrar en el módulo de transmisión/recepción existente la capacidad de consumir mensajes de la cola `QPDF` de RabbitMQ, descargar archivos PDF desde MinIO, validar integridad SHA-256, guardarlos en disco y registrar cada operación en un reporte CSV.

```
                        ┌──────────────────────────────────────────────────┐
                        │            suiteTransmisionRecepcion             │
                        │                                                  │
  ┌──────────┐          │  ┌─────────────┐    ┌─────────────────────┐      │
  │ RabbitMQ │──QPDF──▶ │  │  Controller  │──▶│  Pool de hilos (N)  │      │
  │  (cola)  │ prefetch │  │  (Switch     │   │                     │      │
  └──────────┘   = N    │  │   ON/OFF)    │   │  Hilo 1: descarga   │      │
                        │  └─────────────┘   │  Hilo 2: descarga   │      │
  ┌──────────┐          │                     │  Hilo 3: descarga   │      │
  │  MinIO   │◀─────────┤                    │   ...               │      │
  │ (bucket  │ descargas│                     │  Hilo N: descarga   │      │
  │  "pdf")  │ paralelas│                     └────────┬────────────┘      │
  └──────────┘          │                              │                   │
                        │                     ┌────────▼────────┐          │
                        │                     │  Disco local    │          │
                        │                     │  + Reporte CSV  │          │
                        │                     │  (synchronized) │          │
                        │                     └─────────────────┘          │
                        └──────────────────────────────────────────────────┘
```

**Estrategia de procesamiento: Paralelo con prefetch**

Cuando la cola tiene cientos o miles de mensajes, el procesamiento secuencial es demasiado lento.
La estrategia usa `basicConsume` (push) + `basicQos(prefetch)` + `ExecutorService(N hilos)`:

```
Cola QPDF (1000 msgs) ──prefetch=5──▶ [buffer interno: 5 msgs sin ACK]
                                              │
                                    ┌─────────┼─────────┬─────────┐
                                    ▼         ▼         ▼         ▼
                                 Hilo 1    Hilo 2    Hilo 3    Hilo N
                                 descarga  descarga  descarga  descarga
                                 valida    valida    valida    valida
                                 guarda    guarda    guarda    guarda
                                 ACK       ACK       ACK       ACK
                                    │         │         │         │
                                    └─────────┴─────────┴─────────┘
                                                  │
                                           report.csv
                                         (synchronized)
```

- **`prefetch = N`**: RabbitMQ envía hasta N mensajes sin ACK al consumidor
- **`ExecutorService(N)`**: Cada mensaje se procesa en un hilo del pool
- **Al hacer ACK**: RabbitMQ libera un slot y envía el siguiente mensaje
- **Resultado**: N descargas de MinIO simultáneas → throughput N veces mayor

**Flujo por mensaje (paralelo):**
1. El switch se enciende (ON) → conecta a RabbitMQ y MinIO, lanza N hilos
2. RabbitMQ empuja mensajes JSON al callback (hasta `prefetch` simultáneos)
3. Cada mensaje se despacha a un hilo del pool
4. El hilo parsea: `{messageId, filename, minioObject, checksum, sizeBytes, timestamp}`
5. Descarga el PDF de MinIO bucket `pdf` usando `minioObject`
6. Calcula SHA-256 del contenido descargado
7. Compara con el `checksum` del mensaje
8. Si es válido: guarda en la ruta destino configurada
9. Registra resultado en `report_consumer.csv` (synchronized, incluye ID del consumidor)
10. Hace ACK/NACK del mensaje → RabbitMQ envía el siguiente
11. El switch se apaga (OFF) → cancela el consumer tag, espera que los hilos activos terminen, cierra conexiones

**Estimación de rendimiento (archivos de 5 MB promedio):**

| Hilos | Prefetch | Archivos/min (aprox.) | 1000 archivos |
|-------|----------|-----------------------|---------------|
| 1     | 1        | ~20-60                | ~17-50 min    |
| 5     | 5        | ~100-300              | ~3-10 min     |
| 10    | 10       | ~200-600              | ~2-5 min      |

> El cuello de botella es la red (descarga MinIO), no el CPU. Más hilos = más descargas simultáneas.

---

### 2. Archivos Nuevos a Crear

#### 2.1 Modelo de Dominio

**Proyecto:** `suiteDomain`
**Archivo:** `src/main/java/pe/gob/onpe/suite/domain/MinioMessage.java`

```java
package pe.gob.onpe.suite.domain;

/**
 * Representa un mensaje JSON recibido de la cola QPDF.
 * Contiene los metadatos del archivo PDF almacenado en MinIO.
 */
public class MinioMessage {
    private String messageId;
    private String filename;
    private String minioObject;
    private String checksum;     // SHA-256 calculado por el productor
    private long   sizeBytes;
    private String timestamp;

    // Getters y setters
    public String getMessageId()              { return messageId; }
    public void   setMessageId(String v)      { this.messageId = v; }
    public String getFilename()               { return filename; }
    public void   setFilename(String v)       { this.filename = v; }
    public String getMinioObject()            { return minioObject; }
    public void   setMinioObject(String v)    { this.minioObject = v; }
    public String getChecksum()               { return checksum; }
    public void   setChecksum(String v)       { this.checksum = v; }
    public long   getSizeBytes()              { return sizeBytes; }
    public void   setSizeBytes(long v)        { this.sizeBytes = v; }
    public String getTimestamp()              { return timestamp; }
    public void   setTimestamp(String v)      { this.timestamp = v; }
}
```

#### 2.2 Interfaz de Servicio

**Proyecto:** `suiteTransmisionRecepcionService`
**Archivo:** `src/main/java/pe/gob/onpe/suite/transmisionrecepcion/service/IMinioConsumerService.java`

```java
package pe.gob.onpe.suite.transmisionrecepcion.service;

import pe.gob.onpe.suite.domain.MinioMessage;

/**
 * Servicio para consumir archivos PDF desde MinIO
 * referenciados por mensajes de la cola QPDF.
 */
public interface IMinioConsumerService {

    /**
     * Descarga un archivo de MinIO y lo guarda en la ruta destino.
     *
     * @param msg       Mensaje parseado de la cola QPDF
     * @param outputDir Ruta donde guardar el PDF descargado
     * @return true si la descarga y validación fueron exitosas
     */
    boolean downloadAndValidate(MinioMessage msg, String outputDir);

    /**
     * Calcula el SHA-256 de un array de bytes.
     */
    String sha256Hex(byte[] data);

    /**
     * Descarga el contenido de un objeto de MinIO.
     *
     * @param objectKey Nombre del objeto en el bucket
     * @return Bytes del archivo descargado
     */
    byte[] downloadFromMinio(String objectKey) throws Exception;

    /**
     * Inicializa la conexión a MinIO.
     */
    void initMinioClient(String endpoint, String accessKey, String secretKey, String bucket);

    /**
     * Escribe una línea en el reporte CSV del consumidor.
     */
    void writeReport(String reportPath, String consumerId, String messageId,
                     String filename, String expectedChecksum, String actualChecksum,
                     String status, String savedPath, String timestamp);
}
```

#### 2.3 Implementación del Servicio

**Proyecto:** `suiteTransmisionRecepcionService`
**Archivo:** `src/main/java/pe/gob/onpe/suite/transmisionrecepcion/service/impl/MinioConsumerServiceImpl.java`

```java
package pe.gob.onpe.suite.transmisionrecepcion.service.impl;

import io.minio.GetObjectArgs;
import io.minio.MinioClient;
import pe.gob.onpe.suite.domain.MinioMessage;
import pe.gob.onpe.suite.transmisionrecepcion.service.IMinioConsumerService;

import java.io.*;
import java.nio.file.Files;
import java.nio.file.Path;
import java.nio.file.Paths;
import java.security.MessageDigest;

public class MinioConsumerServiceImpl implements IMinioConsumerService {

    private MinioClient minioClient;
    private String bucket;

    @Override
    public void initMinioClient(String endpoint, String accessKey, String secretKey, String bucket) {
        this.bucket = bucket;
        this.minioClient = MinioClient.builder()
                .endpoint(endpoint)
                .credentials(accessKey, secretKey)
                .build();
    }

    @Override
    public boolean downloadAndValidate(MinioMessage msg, String outputDir) {
        try {
            byte[] pdfBytes = downloadFromMinio(msg.getMinioObject());
            String actualHash = sha256Hex(pdfBytes);
            boolean hashOk = msg.getChecksum().equals(actualHash);
            boolean sizeOk = pdfBytes.length == msg.getSizeBytes();

            if (hashOk && sizeOk) {
                Path out = Paths.get(outputDir, msg.getFilename());
                Files.write(out, pdfBytes);
                return true;
            }
            return false;
        } catch (Exception e) {
            return false;
        }
    }

    @Override
    public byte[] downloadFromMinio(String objectKey) throws Exception {
        InputStream response = minioClient.getObject(
                GetObjectArgs.builder()
                        .bucket(bucket)
                        .object(objectKey)
                        .build()
        );
        try {
            return readAllBytes(response);
        } finally {
            response.close();
        }
    }

    @Override
    public String sha256Hex(byte[] data) {
        try {
            byte[] hash = MessageDigest.getInstance("SHA-256").digest(data);
            StringBuilder sb = new StringBuilder(64);
            for (byte b : hash) {
                sb.append(String.format("%02x", b));
            }
            return sb.toString();
        } catch (Exception e) {
            return "";
        }
    }

    /**
     * Escritura sincronizada: múltiples hilos del pool pueden invocar
     * este método simultáneamente. El synchronized garantiza que las
     * líneas no se entremezclen en el archivo CSV.
     */
    @Override
    public synchronized void writeReport(String reportPath, String consumerId,
                            String messageId, String filename,
                            String expectedChecksum, String actualChecksum,
                            String status, String savedPath, String timestamp) {
        try {
            // append mode: cada llamada añade una línea
            PrintWriter pw = new PrintWriter(new FileWriter(reportPath, true));
            pw.printf("%s,%s,%s,%s,%s,%s,%s,%s%n",
                    consumerId, messageId, filename, expectedChecksum,
                    actualChecksum, status, savedPath, timestamp);
            pw.flush();
            pw.close();
        } catch (IOException e) {
            // Log error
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
}
```

#### 2.4 Vista FXML

**Proyecto:** `suiteTransmisionRecepcion`
**Archivo:** `src/main/resources/pe/gob/onpe/suite/transrecep/view/fxml/DemRxMinioConsumer.fxml`

**Diseño de la vista:**

```
┌─────────────────────────────────────────────────────────────────┐
│  RECEPCIÓN PDF - MinIO + RabbitMQ                               │
├─────────────────────────────────────────────────────────────────┤
│                                                                 │
│  Consumidor: [HOSTNAME]    Cola: QPDF    Estado: [ACTIVO/OFF]   │
│                                                                 │
│  ┌──────────┐  ┌──────────┐                                     │
│  │ INICIAR  │  │ DETENER  │                                     │
│  └──────────┘  └──────────┘                                     │
│                                                                 │
│  ┌─ Progreso ──────────────────────────────────────────────┐    │
│  │ [████████████████░░░░░░░░░░░░░░░░░░░] 45%               │    │
│  └─────────────────────────────────────────────────────────┘    │
│                                                                 │
│  Recibidos: 15   Válidos: 14   Errores: 1   Duplicados: 0      │
│                                                                 │
│  ┌─ Log ───────────────────────────────────────────────────┐    │
│  │ [22/02/2026 10:15:32] Consumidor iniciado               │    │
│  │ [22/02/2026 10:15:33] [VALID] pdf_20260222_101530.pdf   │    │
│  │     | 2.50 MB | sha256=a1b2c3d4e5f6...                  │    │
│  │ [22/02/2026 10:15:35] [VALID] pdf_20260222_101531.pdf   │    │
│  │     | 1.80 MB | sha256=f6e5d4c3b2a1...                  │    │
│  │ [22/02/2026 10:15:36] --- Parcial: recibidos=2          │    │
│  │     validados=2 errores=0 ---                            │    │
│  └─────────────────────────────────────────────────────────┘    │
│                                                                 │
│                                               [SALIR]           │
└─────────────────────────────────────────────────────────────────┘
```

**Estructura FXML** (siguiendo el patrón de `formDemTipo8.fxml`):

```xml
<?xml version="1.0" encoding="UTF-8"?>
<?import javafx.scene.control.*?>
<?import javafx.scene.layout.*?>

<AnchorPane fx:id="anchorPaneCustom" prefHeight="700.0" prefWidth="900.0"
            xmlns="http://javafx.com/javafx/8" xmlns:fx="http://javafx.com/fxml/1">
    <children>
        <VBox spacing="15.0" AnchorPane.leftAnchor="20.0" AnchorPane.rightAnchor="20.0"
              AnchorPane.topAnchor="20.0" AnchorPane.bottomAnchor="60.0">
            <children>
                <!-- Encabezado -->
                <HBox spacing="20.0" alignment="CENTER_LEFT">
                    <Label fx:id="labelConsumerId" text="Consumidor: HOSTNAME"
                           styleClass="labelTiempoMinutos"/>
                    <Label text="Cola: QPDF" styleClass="labelTiempoMinutos"/>
                    <Label fx:id="labelEstado" text="Estado: INACTIVO"
                           styleClass="labelEstadoBloque"/>
                </HBox>

                <!-- Botones INICIAR / DETENER -->
                <HBox spacing="10.0">
                    <Button fx:id="btnIniciar" text="INICIAR"
                            onAction="#onIniciar" styleClass="btn_txrx_azul"
                            prefWidth="150.0" prefHeight="40.0"/>
                    <Button fx:id="btnDetener" text="DETENER" disable="true"
                            onAction="#onDetener" styleClass="btn_pausar_azul"
                            prefWidth="150.0" prefHeight="40.0"/>
                </HBox>

                <!-- Progress Bar -->
                <AnchorPane styleClass="bglabelProgressBar" prefHeight="30.0">
                    <ProgressBar fx:id="pbRecepcion" progress="0.0"
                                 AnchorPane.leftAnchor="5.0" AnchorPane.rightAnchor="5.0"
                                 AnchorPane.topAnchor="5.0" AnchorPane.bottomAnchor="5.0"/>
                </AnchorPane>

                <!-- Contadores -->
                <HBox spacing="30.0">
                    <Label fx:id="labelRecibidos"  text="Recibidos: 0"/>
                    <Label fx:id="labelValidos"    text="Válidos: 0"/>
                    <Label fx:id="labelErrores"    text="Errores: 0"/>
                    <Label fx:id="labelDuplicados" text="Duplicados: 0"/>
                </HBox>

                <!-- TextArea de log -->
                <TextArea fx:id="txtAreaLog" prefHeight="400.0" editable="false"
                          styleClass="txtArea"/>
            </children>
        </VBox>

        <!-- Botón SALIR -->
        <Button fx:id="btnSalir" text="SALIR" onAction="#onSalir"
                styleClass="btn_salir" AnchorPane.bottomAnchor="15.0"
                AnchorPane.rightAnchor="20.0"/>
    </children>
</AnchorPane>
```

#### 2.5 Controlador JavaFX

**Proyecto:** `suiteTransmisionRecepcion`
**Archivo:** `src/main/java/pe/gob/onpe/suite/transrecep/controller/DemRxMinioConsumerController.java`

```java
package pe.gob.onpe.suite.transrecep.controller;

import com.google.gson.Gson;
import com.google.gson.JsonObject;
import com.rabbitmq.client.AMQP;
import com.rabbitmq.client.Channel;
import com.rabbitmq.client.Connection;
import com.rabbitmq.client.ConnectionFactory;
import com.rabbitmq.client.DefaultConsumer;
import com.rabbitmq.client.Envelope;
import javafx.application.Platform;
import javafx.fxml.FXML;
import javafx.fxml.Initializable;
import javafx.scene.control.*;
import javafx.scene.layout.AnchorPane;
import javafx.stage.Stage;
import org.springframework.beans.factory.annotation.Autowired;
import pe.gob.onpe.suite.common.global.DeclaracionComun;
import pe.gob.onpe.suite.domain.MinioMessage;
import pe.gob.onpe.suite.transmisionrecepcion.service.IMinioConsumerService;

import java.io.File;
import java.io.FileWriter;
import java.io.IOException;
import java.io.PrintWriter;
import java.net.InetAddress;
import java.net.URL;
import java.nio.charset.StandardCharsets;
import java.text.SimpleDateFormat;
import java.util.Date;
import java.util.ResourceBundle;
import java.util.Set;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicLong;

public class DemRxMinioConsumerController implements Initializable {

    @Autowired
    private IMinioConsumerService minioConsumerService;

    // --- Componentes FXML ---
    @FXML private AnchorPane anchorPaneCustom;
    @FXML private Label labelConsumerId;
    @FXML private Label labelEstado;
    @FXML private Button btnIniciar;
    @FXML private Button btnDetener;
    @FXML private ProgressBar pbRecepcion;
    @FXML private Label labelRecibidos;
    @FXML private Label labelValidos;
    @FXML private Label labelErrores;
    @FXML private Label labelDuplicados;
    @FXML private TextArea txtAreaLog;
    @FXML private Button btnSalir;

    // --- Estado interno (thread-safe para acceso desde pool de hilos) ---
    private final AtomicBoolean running = new AtomicBoolean(false);
    private final AtomicInteger countReceived   = new AtomicInteger(0);
    private final AtomicInteger countValid      = new AtomicInteger(0);
    private final AtomicInteger countErrors     = new AtomicInteger(0);
    private final AtomicInteger countDuplicates = new AtomicInteger(0);
    private final AtomicLong    totalBytes      = new AtomicLong(0);

    // Set thread-safe para detección de duplicados (acceso concurrente desde N hilos)
    private final Set<String> seenMessageIds = ConcurrentHashMap.newKeySet();

    // Pool de hilos para procesamiento paralelo de mensajes
    private ExecutorService workerPool;
    private Connection rabbitConnection;
    private Channel rabbitChannel;
    private String consumerTag;     // Tag para cancelar el consumidor RabbitMQ
    private String consumerId;
    private String reportPath;
    private boolean reportInitialized = false;

    // Configuración de paralelismo (configurable via DeclaracionComun)
    private static final int CONSUMER_THREADS  = 5;   // Hilos de descarga paralela
    private static final int PREFETCH_COUNT    = 5;   // Mensajes sin ACK simultáneos

    @Override
    public void initialize(URL location, ResourceBundle resources) {
        try {
            consumerId = InetAddress.getLocalHost().getHostName();
        } catch (Exception e) {
            consumerId = "unknown";
        }
        labelConsumerId.setText("Consumidor: " + consumerId);
        labelEstado.setText("Estado: INACTIVO");

        reportPath = DeclaracionComun.MINIO_REPORTS_DIR + "/report_consumer.csv";
    }

    // ==================================================================
    // Switch ON: Iniciar consumo paralelo
    // ==================================================================

    @FXML
    private void onIniciar() {
        if (running.get()) return;
        running.set(true);

        btnIniciar.setDisable(true);
        btnDetener.setDisable(false);
        btnSalir.setDisable(true);
        labelEstado.setText("Estado: ACTIVO");

        appendLog("Iniciando consumidor con " + CONSUMER_THREADS
                + " hilos, prefetch=" + PREFETCH_COUNT + "...");

        // Inicializar MinIO
        minioConsumerService.initMinioClient(
                DeclaracionComun.MINIO_ENDPOINT,
                DeclaracionComun.MINIO_ACCESS_KEY,
                DeclaracionComun.MINIO_SECRET_KEY,
                DeclaracionComun.MINIO_BUCKET
        );

        // Inicializar reporte CSV (encabezado una sola vez)
        if (!reportInitialized) {
            initReport();
            reportInitialized = true;
        }

        // Crear pool de hilos para procesamiento paralelo
        workerPool = Executors.newFixedThreadPool(CONSUMER_THREADS);

        // Lanzar conexión RabbitMQ en hilo aparte (no bloquear UI)
        new Thread(new Runnable() {
            @Override
            public void run() {
                startConsuming();
            }
        }).start();
    }

    // ==================================================================
    // Switch OFF: Detener consumo (espera que hilos activos terminen)
    // ==================================================================

    @FXML
    private void onDetener() {
        if (!running.get()) return;
        running.set(false);

        appendLog("Deteniendo consumidor...");
        btnDetener.setDisable(true);

        // Cerrar en hilo separado para no bloquear UI
        new Thread(new Runnable() {
            @Override
            public void run() {
                try {
                    // 1. Cancelar el consumer tag (deja de recibir mensajes nuevos)
                    if (consumerTag != null && rabbitChannel != null
                            && rabbitChannel.isOpen()) {
                        rabbitChannel.basicCancel(consumerTag);
                    }

                    // 2. Esperar que los hilos activos terminen su descarga actual
                    if (workerPool != null) {
                        workerPool.shutdown();
                        if (!workerPool.awaitTermination(60, TimeUnit.SECONDS)) {
                            workerPool.shutdownNow();
                        }
                    }

                    // 3. Cerrar canal y conexión RabbitMQ
                    if (rabbitChannel != null && rabbitChannel.isOpen()) {
                        try { rabbitChannel.close(); } catch (Exception ignored) { }
                    }
                    if (rabbitConnection != null && rabbitConnection.isOpen()) {
                        try { rabbitConnection.close(); } catch (Exception ignored) { }
                    }
                } catch (Exception e) {
                    // ignorar errores al cerrar
                }

                Platform.runLater(new Runnable() {
                    @Override
                    public void run() {
                        btnIniciar.setDisable(false);
                        btnDetener.setDisable(true);
                        btnSalir.setDisable(false);
                        labelEstado.setText("Estado: INACTIVO");
                        appendLog("Consumidor detenido. Totales: recibidos="
                                + countReceived.get() + " validos=" + countValid.get()
                                + " errores=" + countErrors.get());
                    }
                });
            }
        }).start();
    }

    @FXML
    private void onSalir() {
        if (running.get()) {
            onDetener();
        }
        Stage stage = (Stage) btnSalir.getScene().getWindow();
        stage.close();
    }

    // ==================================================================
    // Consumo paralelo con basicConsume (push) + pool de hilos
    // ==================================================================

    private void startConsuming() {
        final Gson gson = new Gson();

        try {
            // --- Conectar a RabbitMQ ---
            ConnectionFactory factory = new ConnectionFactory();
            factory.setHost(DeclaracionComun.RABBIT_IP_LIMA);
            factory.setUsername("RABBIT$MQ");
            factory.setPassword(DeclaracionComun.RABBIT_PASS);
            factory.setAutomaticRecoveryEnabled(true);
            factory.setNetworkRecoveryInterval(5000);

            rabbitConnection = factory.newConnection();
            rabbitChannel = rabbitConnection.createChannel();

            // Declarar cola (idempotente)
            rabbitChannel.queueDeclare("QPDF", true, false, false, null);

            // Prefetch: limita cuántos mensajes sin ACK puede haber simultáneamente.
            // Esto controla la presión de memoria: con prefetch=5 y archivos de 50MB,
            // máximo 5 x 50MB = 250MB en RAM al mismo tiempo.
            rabbitChannel.basicQos(PREFETCH_COUNT);

            appendLog("Conectado a RabbitMQ: " + DeclaracionComun.RABBIT_IP_LIMA);
            appendLog("Escuchando cola QPDF (prefetch=" + PREFETCH_COUNT + ")...");

            // --- Registrar consumidor con callback (push) ---
            // RabbitMQ invoca handleDelivery() cada vez que hay un mensaje disponible.
            // El mensaje se despacha al pool de hilos para procesamiento paralelo.
            consumerTag = rabbitChannel.basicConsume("QPDF", false,
                    new DefaultConsumer(rabbitChannel) {
                @Override
                public void handleDelivery(String tag, final Envelope envelope,
                        AMQP.BasicProperties properties, final byte[] body)
                        throws IOException {

                    if (!running.get()) {
                        // Switch apagado: rechazar mensaje (vuelve a la cola)
                        rabbitChannel.basicNack(
                                envelope.getDeliveryTag(), false, true);
                        return;
                    }

                    // Despachar al pool de hilos
                    workerPool.submit(new Runnable() {
                        @Override
                        public void run() {
                            long deliveryTag = envelope.getDeliveryTag();
                            try {
                                String json = new String(body, StandardCharsets.UTF_8);
                                processMessage(json, gson, deliveryTag);
                            } catch (Exception e) {
                                appendLog("[ERROR] " + e.getMessage());
                                try {
                                    rabbitChannel.basicNack(
                                            deliveryTag, false, true);
                                } catch (IOException ignored) { }
                            }
                        }
                    });
                }
            });

            appendLog("Consumer registrado (tag=" + consumerTag + ")");

        } catch (Exception e) {
            appendLog("[ERROR] Conexion RabbitMQ: " + e.getMessage());
            Platform.runLater(new Runnable() {
                @Override
                public void run() {
                    running.set(false);
                    btnIniciar.setDisable(false);
                    btnDetener.setDisable(true);
                    btnSalir.setDisable(false);
                    labelEstado.setText("Estado: ERROR");
                }
            });
        }
    }

    // ==================================================================
    // Procesamiento de un mensaje (ejecuta en hilo del pool)
    // ==================================================================

    private void processMessage(String json, Gson gson, long deliveryTag)
            throws Exception {

        JsonObject obj = gson.fromJson(json, JsonObject.class);

        MinioMessage msg = new MinioMessage();
        msg.setMessageId(obj.get("messageId").getAsString());
        msg.setFilename(obj.get("filename").getAsString());
        msg.setMinioObject(obj.get("minioObject").getAsString());
        msg.setChecksum(obj.get("checksum").getAsString());
        msg.setSizeBytes(obj.get("sizeBytes").getAsLong());
        msg.setTimestamp(obj.get("timestamp").getAsString());

        String timestamp = new SimpleDateFormat("yyyy-MM-dd'T'HH:mm:ss")
                .format(new Date());

        // --- Detección de duplicados (ConcurrentHashMap.newKeySet = thread-safe) ---
        if (!seenMessageIds.add(msg.getMessageId())) {
            countDuplicates.incrementAndGet();
            appendLog("[DUPLICATE] " + msg.getFilename());
            updateCounters();
            minioConsumerService.writeReport(reportPath, consumerId,
                    msg.getMessageId(), msg.getFilename(), msg.getChecksum(),
                    "", "DUPLICATE", "", timestamp);
            rabbitChannel.basicAck(deliveryTag, false);
            return;
        }

        // --- Descargar de MinIO (operación pesada, se beneficia del paralelismo) ---
        byte[] pdfBytes = minioConsumerService.downloadFromMinio(msg.getMinioObject());
        String actualHash = minioConsumerService.sha256Hex(pdfBytes);
        boolean hashOk = msg.getChecksum().equals(actualHash);
        boolean sizeOk = pdfBytes.length == msg.getSizeBytes();

        countReceived.incrementAndGet();
        totalBytes.addAndGet(pdfBytes.length);

        if (hashOk && sizeOk) {
            // --- Guardar archivo validado ---
            String outputDir = DeclaracionComun.MINIO_OUTPUT_DIR;
            java.nio.file.Files.write(
                    java.nio.file.Paths.get(outputDir, msg.getFilename()), pdfBytes);

            countValid.incrementAndGet();
            String savedPath = outputDir + "/" + msg.getFilename();

            appendLog("[VALID]  " + msg.getFilename()
                    + " | " + String.format("%.2f", pdfBytes.length / 1048576.0)
                    + " MB | sha256=" + actualHash.substring(0, 16) + "...");

            minioConsumerService.writeReport(reportPath, consumerId,
                    msg.getMessageId(), msg.getFilename(), msg.getChecksum(),
                    actualHash, "VALID", savedPath, timestamp);

            rabbitChannel.basicAck(deliveryTag, false);
        } else {
            // --- Error de integridad ---
            countErrors.incrementAndGet();
            String status = hashOk ? "SIZE_MISMATCH" : "CHECKSUM_MISMATCH";

            appendLog("[" + status + "] " + msg.getFilename()
                    + " | esperado=" + msg.getChecksum().substring(0, 16)
                    + " | calculado=" + actualHash.substring(0, 16));

            minioConsumerService.writeReport(reportPath, consumerId,
                    msg.getMessageId(), msg.getFilename(), msg.getChecksum(),
                    actualHash, status, "", timestamp);

            // NACK sin requeue: el archivo está corrupto en MinIO,
            // reintentarlo no lo arreglará
            rabbitChannel.basicNack(deliveryTag, false, false);
        }

        updateCounters();

        // Log parcial cada 10 archivos
        int total = countReceived.get();
        if (total > 0 && total % 10 == 0) {
            appendLog("--- Parcial: recibidos=" + total
                    + " validos=" + countValid.get()
                    + " errores=" + countErrors.get()
                    + " | " + String.format("%.2f", totalBytes.get() / 1048576.0)
                    + " MB totales ---");
        }
    }

    // ==================================================================
    // Utilidades de UI (todas thread-safe via Platform.runLater)
    // ==================================================================

    private void appendLog(final String message) {
        final String line = "[" + new SimpleDateFormat("dd/MM/yyyy HH:mm:ss")
                .format(new Date()) + "] " + message;
        Platform.runLater(new Runnable() {
            @Override
            public void run() {
                txtAreaLog.appendText(line + "\n");
            }
        });
    }

    private void updateCounters() {
        Platform.runLater(new Runnable() {
            @Override
            public void run() {
                labelRecibidos.setText("Recibidos: " + countReceived.get());
                labelValidos.setText("Válidos: " + countValid.get());
                labelErrores.setText("Errores: " + countErrors.get());
                labelDuplicados.setText("Duplicados: " + countDuplicates.get());
            }
        });
    }

    private void initReport() {
        try {
            File dir = new File(DeclaracionComun.MINIO_REPORTS_DIR);
            if (!dir.exists()) dir.mkdirs();

            File reportFile = new File(reportPath);
            if (!reportFile.exists()) {
                PrintWriter pw = new PrintWriter(new FileWriter(reportPath, false));
                pw.println("consumerId,messageId,filename,expectedChecksum,"
                        + "actualChecksum,status,savedPath,timestamp");
                pw.flush();
                pw.close();
            }
        } catch (Exception e) {
            appendLog("[ERROR] No se pudo inicializar el reporte: "
                    + e.getMessage());
        }
    }
}
```

**Notas sobre el controlador:**
- **`basicConsume` (push)** en vez de `basicGet` (pull): RabbitMQ empuja mensajes al callback, sin polling
- **`basicQos(PREFETCH_COUNT)`**: Limita mensajes sin ACK simultáneos → controla presión de memoria
- **`ExecutorService(CONSUMER_THREADS)`**: Pool de hilos para descargas paralelas de MinIO
- **`ConcurrentHashMap.newKeySet()`**: Set thread-safe para duplicados (acceso desde N hilos)
- **`AtomicBoolean running`**: Switch on/off thread-safe
- **`basicCancel(consumerTag)`**: Al apagar, cancela la suscripción antes de cerrar → no se pierden mensajes
- **`workerPool.awaitTermination(60s)`**: Espera que descargas en curso terminen antes de cerrar
- **`Platform.runLater()`**: Actualiza UI desde hilos de fondo (patrón existente del sistema)
- **Clases anónimas**: En vez de lambdas, para compatibilidad total con Java 8 (1.8.0_45)

---

### 3. Archivos Existentes a Modificar

#### 3.1 Dependencias Maven

**Archivo:** `suiteTransmisionRecepcionService/pom.xml`

Agregar dentro de `<dependencies>`:

```xml
<!-- MinIO Java SDK (compatible con Java 8) -->
<dependency>
    <groupId>io.minio</groupId>
    <artifactId>minio</artifactId>
    <version>8.5.7</version>
</dependency>

<!-- JSON (Gson) -->
<dependency>
    <groupId>com.google.code.gson</groupId>
    <artifactId>gson</artifactId>
    <version>2.10.1</version>
</dependency>
```

**Archivo:** `suiteTransmisionRecepcion/pom.xml`

Agregar dentro de `<dependencies>`:

```xml
<!-- MinIO Java SDK -->
<dependency>
    <groupId>io.minio</groupId>
    <artifactId>minio</artifactId>
    <version>8.5.7</version>
</dependency>

<!-- JSON (Gson) -->
<dependency>
    <groupId>com.google.code.gson</groupId>
    <artifactId>gson</artifactId>
    <version>2.10.1</version>
</dependency>
```

> **Nota:** Si Gson ya existe como dependencia transitiva, verificar antes de agregar. MinIO SDK 8.5.7 es la última versión compatible con Java 8.

#### 3.2 Spring Configuration Factory

**Archivo:** `suiteTransmisionRecepcionService/src/main/java/pe/gob/onpe/suite/transmisionrecepcion/service/impl/TxRxServiceFactory.java`

Agregar nuevo bean:

```java
@Bean
public IMinioConsumerService minioConsumerService() {
    return new MinioConsumerServiceImpl();
}
```

E importar:

```java
import pe.gob.onpe.suite.transmisionrecepcion.service.IMinioConsumerService;
import pe.gob.onpe.suite.transmisionrecepcion.service.impl.MinioConsumerServiceImpl;
```

#### 3.3 Constantes Globales

**Archivo:** `suiteCommon/.../DeclaracionComun.java`

Agregar nuevas constantes estáticas:

```java
// --- MinIO Configuration ---
public static String MINIO_ENDPOINT   = "http://192.168.48.201:9000";
public static String MINIO_ACCESS_KEY = "admin";
public static String MINIO_SECRET_KEY = "admin123";
public static String MINIO_BUCKET     = "pdf";
public static String MINIO_OUTPUT_DIR = "W:/destino";
public static String MINIO_REPORTS_DIR = "W:/reports";
```

> Estos valores se pueden cargar desde base de datos en `MainTrRxController.initialize()` usando `comunService.entregar_valoresParametro()`, igual que se hace con `RABBIT_IP_LIMA`, `RABBIT_IP_BK`, etc.

#### 3.4 Controller Factory

**Archivo:** `suiteTransmisionRecepcion/.../TransmisionControllerFactory.java`

Agregar bean del controlador:

```java
@Bean
@Scope(value = "prototype")
public DemRxMinioConsumerController demRxMinioConsumerController() {
    return loadController("view/fxml/DemRxMinioConsumer.fxml");
}
```

#### 3.5 Menú de Recepción

**Archivo:** `MainTrRxController.java`

Agregar una nueva opción al menú de recepción que abra la ventana `DemRxMinioConsumer.fxml`, siguiendo el mismo patrón que se usa para abrir `DemRxDatosRabbitMQBloque.fxml`.

---

### 4. Formato del Reporte CSV

**Archivo generado:** `{MINIO_REPORTS_DIR}/report_consumer.csv`

| Columna | Descripción | Ejemplo |
|---|---|---|
| `consumerId` | Hostname de la máquina consumidora | `PC-RECEPCION-01` |
| `messageId` | UUID del mensaje (del productor) | `a1b2c3d4-e5f6-...` |
| `filename` | Nombre del archivo PDF | `pdf_20260222_101530_0001.pdf` |
| `expectedChecksum` | SHA-256 enviado por el productor | `a1b2c3d4e5f6...` |
| `actualChecksum` | SHA-256 calculado tras descarga | `a1b2c3d4e5f6...` |
| `status` | Estado de la operación | `VALID`, `CHECKSUM_MISMATCH`, `SIZE_MISMATCH`, `DUPLICATE` |
| `savedPath` | Ruta donde se guardó (vacío si error) | `W:/destino/pdf_...pdf` |
| `timestamp` | Fecha/hora del procesamiento | `2026-02-22T10:15:32` |

**Ejemplo:**

```csv
consumerId,messageId,filename,expectedChecksum,actualChecksum,status,savedPath,timestamp
PC-RECEPCION-01,a1b2c3d4-e5f6-7890-abcd-ef1234567890,pdf_20260222_101530_0001.pdf,a1b2c3d4e5f6...,a1b2c3d4e5f6...,VALID,W:/destino/pdf_20260222_101530_0001.pdf,2026-02-22T10:15:32
PC-RECEPCION-01,b2c3d4e5-f6a1-7890-abcd-ef1234567891,pdf_20260222_101531_0002.pdf,f6e5d4c3b2a1...,f6e5d4c3b2a1...,VALID,W:/destino/pdf_20260222_101531_0002.pdf,2026-02-22T10:15:35
PC-RECEPCION-02,c3d4e5f6-a1b2-7890-abcd-ef1234567892,pdf_20260222_101532_0003.pdf,1234abcd5678...,1234abcd5678...,VALID,W:/destino/pdf_20260222_101532_0003.pdf,2026-02-22T10:15:38
```

> Nótese que `PC-RECEPCION-01` y `PC-RECEPCION-02` son consumidores diferentes procesando archivos de la misma cola.

---

### 5. Múltiples Consumidores

#### 5.1 Distribución de mensajes

RabbitMQ distribuye mensajes entre consumidores conectados a la misma cola usando **round-robin**:

```
                         ┌─ Consumidor A (PC-01) ── msg 1, 3, 5...
   Cola QPDF ──────────┤
                         └─ Consumidor B (PC-02) ── msg 2, 4, 6...
```

- Cada mensaje se entrega a **un solo** consumidor (no se duplica)
- Si un consumidor hace NACK, el mensaje vuelve a la cola para otro consumidor
- Si un consumidor se desconecta, sus mensajes sin ACK se redistribuyen

#### 5.2 Reportes por instancia

Cada consumidor escribe su propio archivo CSV con su `consumerId`. Para consolidar:

- **Opción A**: Cada instancia escribe en su propio directorio local (ej: `W:/reports/report_consumer.csv` en cada PC)
- **Opción B**: Todas escriben al mismo archivo en una ruta de red compartida (requiere `append` con sincronización)

**Recomendación**: Opción A (cada PC escribe localmente). Luego se consolidan con el `ReportComparator` que ya existe en la PoC, ajustado para leer múltiples CSVs.

#### 5.3 Identificación automática

```java
String consumerId = InetAddress.getLocalHost().getHostName();
// Resultado: "PC-RECEPCION-01", "PC-RECEPCION-02", etc.
```

No requiere configuración manual. Si se necesitara distinguir múltiples instancias en la misma máquina, se puede agregar un sufijo PID:

```java
String consumerId = InetAddress.getLocalHost().getHostName()
        + "-" + ProcessHandle.current().pid(); // Solo Java 9+
```

> Para Java 8, usar `ManagementFactory.getRuntimeMXBean().getName()` que retorna `PID@hostname`.

---

### 6. Consideraciones Técnicas

#### 6.1 Compatibilidad Java 8

- **No usar**: `List.of()`, `Map.of()`, `Stream.toList()`, `var`, records, text blocks, `HexFormat`
- **SHA-256**: Usar `String.format("%02x", b)` en loop (ya implementado en service)
- **Clases anónimas**: Usar `new Runnable() { ... }` en lugar de lambdas si se requiere compatibilidad estricta con 1.8.0_45
- **InputStream.readAllBytes()**: No existe en Java 8, usar `ByteArrayOutputStream` + loop

#### 6.2 Thread Safety (crítico para procesamiento paralelo)

| Recurso | Mecanismo | Por qué |
|---|---|---|
| `running` (switch on/off) | `AtomicBoolean` | Leído desde N hilos del pool + hilo UI |
| Contadores (recibidos, válidos, errores) | `AtomicInteger` / `AtomicLong` | Incrementados concurrentemente desde N hilos |
| `seenMessageIds` (duplicados) | `ConcurrentHashMap.newKeySet()` | `add()` desde N hilos simultáneos |
| `writeReport()` (CSV) | `synchronized` en el método | Evita que líneas se entremezclen en el archivo |
| Componentes JavaFX (labels, TextArea) | `Platform.runLater()` | JavaFX solo permite actualizaciones desde el Application Thread |
| `rabbitChannel.basicAck/Nack` | Thread-safe por diseño de RabbitMQ client | Cada hilo puede hacer ACK/NACK de su propio deliveryTag |

#### 6.3 Reconexión

- `ConnectionFactory.setAutomaticRecoveryEnabled(true)` habilita reconexión automática de RabbitMQ
- Si MinIO falla al descargar, el mensaje hace NACK con `requeue=true` → vuelve a la cola para reintento
- Si el checksum no coincide, NACK con `requeue=false` → el archivo está corrupto en MinIO, no tiene sentido reintentar
- El consumer tag se mantiene activo tras reconexión automática de RabbitMQ

#### 6.4 Rendimiento y Memoria

**Modelo de procesamiento:**
- `basicConsume` (push): RabbitMQ empuja mensajes al callback → latencia mínima (sin polling)
- `basicQos(prefetch)`: Controla cuántos mensajes se procesan simultáneamente
- `ExecutorService(N)`: N hilos descargan de MinIO en paralelo

**Control de memoria:**
```
Memoria máxima en uso = prefetch × tamaño máximo de archivo
Ejemplo: prefetch=5, archivos de 50 MB → 5 × 50 MB = 250 MB
```

**Valores recomendados según escenario:**

| Escenario | Hilos | Prefetch | RAM estimada | Throughput |
|---|---|---|---|---|
| PC de escritorio básico | 3 | 3 | ~150 MB | ~60-180 arch/min |
| PC con buena red LAN | 5 | 5 | ~250 MB | ~100-300 arch/min |
| Servidor dedicado | 10 | 10 | ~500 MB | ~200-600 arch/min |

> Ajustar `CONSUMER_THREADS` y `PREFETCH_COUNT` según la capacidad de la máquina y la red.

**Flujo de apagado limpio (switch OFF):**
1. `basicCancel(consumerTag)` → RabbitMQ deja de enviar mensajes nuevos
2. `workerPool.shutdown()` → No acepta nuevas tareas
3. `awaitTermination(60s)` → Espera que las descargas en curso terminen y hagan ACK
4. Cierra canal y conexión → Mensajes sin ACK vuelven automáticamente a la cola

---

### 7. Resumen de Archivos

| Acción | Proyecto | Archivo |
|---|---|---|
| **CREAR** | suiteDomain | `MinioMessage.java` |
| **CREAR** | suiteTransmisionRecepcionService | `IMinioConsumerService.java` |
| **CREAR** | suiteTransmisionRecepcionService | `MinioConsumerServiceImpl.java` |
| **CREAR** | suiteTransmisionRecepcion | `DemRxMinioConsumer.fxml` |
| **CREAR** | suiteTransmisionRecepcion | `DemRxMinioConsumerController.java` |
| **MODIFICAR** | suiteTransmisionRecepcionService | `pom.xml` (agregar MinIO + Gson) |
| **MODIFICAR** | suiteTransmisionRecepcion | `pom.xml` (agregar MinIO + Gson) |
| **MODIFICAR** | suiteTransmisionRecepcionService | `TxRxServiceFactory.java` (nuevo bean) |
| **MODIFICAR** | suiteTransmisionRecepcion | `TransmisionControllerFactory.java` (nuevo bean) |
| **MODIFICAR** | suiteCommon | `DeclaracionComun.java` (constantes MinIO) |
| **MODIFICAR** | suiteTransmisionRecepcion | `MainTrRxController.java` (menú RX) |

---

## PRODUCTOR (SIDEI - sendiMain)

### 1. Visión General

Se integró en la aplicación SIDEI (`sendiMain`) la capacidad de transmitir archivos PDF vía MinIO + RabbitMQ. Se creó un nuevo controller (`DemTxImagenesRabbitMQController`) clonando la arquitectura del controller FTP existente (`DemTxImagenesFTPController`) y adaptándolo con procesamiento paralelo, validación SHA-256 y carga de parámetros desde BD Oracle.

```
                    ┌─────────────────────────────────────────────────────┐
                    │                    SIDEI (sendiMain)                 │
                    │                                                     │
  W:\Calidad1\      │  ┌──────────────────┐    ┌──────────────────┐      │
  {color}\*.pdf ──▶ │  │  Controller       │──▶│  Timer + Task     │      │
                    │  │  (TRANSMITIR/     │   │  (JavaFX binding) │      │
                    │  │   PAUSAR)         │   │                   │      │
                    │  └──────────────────┘   │  1. Leer bytes    │      │
                    │                          │  2. SHA-256       │      │
  ┌──────────┐      │                          │  3. MinIO upload  │      │
  │  MinIO   │◀─────┤                          │  4. RabbitMQ pub  │      │
  │ (bucket  │upload │                          │  5. Mover archivo │      │
  │  "pdf")  │      │                          │  6. Actualizar BD │      │
  └──────────┘      │                          │  7. Progress bar  │      │
                    │                          └──────────────────┘      │
  ┌──────────┐      │                                                     │
  │ RabbitMQ │◀─────┤  JSON: {messageId, filename, checksum, ...}         │
  │  QPDF    │ pub  │                                                     │
  └──────────┘      │  W:\Enviadas\{color}\ ◀── archivos procesados       │
                    └─────────────────────────────────────────────────────┘
```

### 2. Comparativa: Enfoque FTP actual vs MinIO+RabbitMQ

| Aspecto | FTP actual (`DemTxImagenesFTPController`) | Nuevo (`DemTxImagenesRabbitMQController`) |
|---|---|---|
| **Detección archivos** | Timer cada N seg → `cargarRutaImagenes()` | **Igual** — mismo timer + Task binding |
| **Procesamiento** | Secuencial, máx 5 archivos/ciclo (hardcodeado) | **Paralelo** (pool de N hilos), batch configurable desde BD |
| **Envío** | FTP upload (`ftpCliente.uploadFileFTP()`) + sleep 1s obligatorio | MinIO `putObject` (rápido, red local, sin sleep innecesarios) |
| **Conexión** | Abre/cierra FTP por cada archivo | Conexión persistente MinIO + RabbitMQ durante toda la sesión |
| **Integridad** | Ninguna | SHA-256 antes de enviar, incluido en mensaje JSON |
| **Notificación** | No usa cola | RabbitMQ publish JSON a cola QPDF |
| **Post-envío** | `actualizarEstadoTransmitida()` + mover a Enviadas | **Igual** — misma llamada a BD + mover (con `synchronized` para seguridad) |
| **UI** | Task binding (progress, log, porcentaje) | Task binding + **contadores acumulativos** (Enviados, Errores, Pendientes) |
| **Estabilidad archivos** | No verifica si el archivo terminó de copiarse | **`isComplete()`** — verifica tamaño estable antes de procesar |
| **Duplicados** | Sin control | **`ConcurrentHashMap`** — evita reprocesar archivos en el mismo ciclo |
| **Thread-safety UI** | `disableButtons()` llamado desde hilo background (bug) | Envuelto en `Platform.runLater()` (corregido) |
| **Thread-safety contadores** | `int count` simple | `AtomicInteger` (thread-safe para N hilos) |
| **Thread-safety log** | Sin protección | `synchronized(logLock)` |
| **Carga de parámetros** | FTP: `UsuarioApi` → `LoginController` (Base64 desde API) | MinIO/RabbitMQ: BD Oracle tabla PARAMETROS → `MainSigmaController.setearParametrosGlobales()` |

**Estrategia de paralelismo seguro:**
```
Batch de 20 archivos → ExecutorService(4 hilos)

  Hilo 1: archivo1 → leer → SHA-256 → MinIO → RabbitMQ(canal1) → move → synchronized{DB} → progress++
  Hilo 2: archivo2 → leer → SHA-256 → MinIO → RabbitMQ(canal2) → move → synchronized{DB} → progress++
  Hilo 3: archivo3 → leer → SHA-256 → MinIO → RabbitMQ(canal3) → move → synchronized{DB} → progress++
  Hilo 4: archivo4 → leer → SHA-256 → MinIO → RabbitMQ(canal4) → move → synchronized{DB} → progress++
         ↓ (al terminar, toma el siguiente)
  Hilo 1: archivo5 → ...

  Operaciones pesadas (paralelas): leer bytes (~100ms) + SHA-256 (~50ms) + MinIO upload (~500ms)
  Operación serializada (rápida):  synchronized { actualizarEstadoTransmitida() } (~1ms)
```

**Nota:** Los ciclos NO se superponen. El flag `isRunning` impide que un nuevo ciclo arranque hasta que el anterior termine completamente. Cada 30 segundos (configurable) se procesa UN batch; no hay acumulación de hilos.

| Recurso compartido | Mecanismo de protección | Por qué |
|---|---|---|
| RabbitMQ Channel | Cada hilo crea su propio canal | Los canales no son thread-safe |
| `actualizarEstadoTransmitida()` | `synchronized(dbLock)` | Seguridad, aunque cada hilo actualiza fila diferente |
| Contadores (enviados, errores) | `AtomicInteger` | Incremento concurrente desde N hilos |
| Progress bar | `Task.updateProgress()` | Thread-safe por diseño de JavaFX Task |
| TextArea log | `synchronized(logLock)` + `updateMessage()` | Múltiples hilos escriben al log simultáneamente |
| Labels UI (botones, contadores) | `Platform.runLater()` | JavaFX solo permite actualizaciones desde Application Thread |
| Set de duplicados | `Collections.newSetFromMap(ConcurrentHashMap)` | Acceso concurrente desde N hilos |

**Tiempo estimado batch de 20 archivos (5MB promedio):**

| Hilos | Tiempo aprox. | Mejora |
|---|---|---|
| 1 (secuencial, FTP) | ~20 seg + sleeps | base |
| 4 (paralelo, MinIO) | ~5 seg | 4x |

### 3. Archivos Creados

#### 3.1 Controller: `DemTxImagenesRabbitMQController.java`

**Proyecto:** `sendiMain`
**Ruta:** `src/main/java/pe/gob/onpe/sendi/main/controller/DemTxImagenesRabbitMQController.java`

Controller creado como clon de `DemTxImagenesFTPController.java` con las siguientes diferencias:

**Campos nuevos (reemplazan los de FTP):**

| Campo FTP eliminado | Campo nuevo | Propósito |
|---|---|---|
| `FTPClientUtil ftpCliente` | `MinioClient minioClient` | Cliente MinIO persistente |
| `String userName, password, server; int port` | 14 campos MinIO/RabbitMQ | Configuración completa |
| — | `Connection rabbitConnection` | Conexión RabbitMQ persistente |
| — | `Gson gson` | Serialización JSON de mensajes |
| — | `Object dbLock` | Sincronización para acceso a BD |
| — | `Object logLock` | Sincronización para escritura de log |
| — | `AtomicInteger contadorEnviados, contadorErrores` | Contadores thread-safe |
| — | `Set<String> archivosEnProceso` | Detección de duplicados (ConcurrentHashMap) |
| — | `Label labelEnviados, labelErrores, labelPendientes` | Contadores visuales en UI |

**Métodos — Mapeo de cambios respecto al FTP:**

| Método FTP | Método RabbitMQ | Cambios aplicados |
|---|---|---|
| `Constructor()` | `Constructor()` | Lee 14 params de `ConstantCommon`. Crea MinioClient + RabbitMQ Connection persistentes. Declara topología (exchange+queue+bind) |
| `init()` | `init()` | Título cambiado a `SENDI_NAME_TX_IMAGENES_RABBITMQ`. Usa clases anónimas en vez de lambdas |
| `WorkerFTP()` | `WorkerMinio()` | **Paralelo** via `ExecutorService.newFixedThreadPool(threadPoolSize)`. Contadores `AtomicInteger`. `disableButtons(false)` envuelto en `Platform.runLater()` |
| `procesarFile()` (secuencial) | `procesarFilesParallel()` + `procesarFile()` | Divide en N hilos. Cada hilo: canal RabbitMQ propio → leer → SHA-256 → MinIO → RabbitMQ → move → `synchronized{BD}` |
| — | `isComplete()` | **NUEVO**: Verifica estabilidad de tamaño (200ms) antes de procesar |
| — | `updateCounters()` | **NUEVO**: Actualiza labels via `Platform.runLater()` |
| — | `sha256Hex()` | **NUEVO**: Hash SHA-256 Java 8 compatible |
| `transmitir()` | `transmitir()` | **Corregido**: Toda operación UI envuelta en `Platform.runLater()` (FTP tenía bug `IllegalStateException`) |
| `cargarRutaImagenes()` | `cargarRutaImagenes()` | Batch size configurable (FTP: hardcodeado a 5). Filtro de duplicados con `archivosEnProceso` |
| `executeTask()` | `executeTask()` | Null check en `executor` antes de `shutdownNow()` |
| `btnCerrarAction()` | `btnCerrarAction()` | Agrega cierre de `rabbitConnection` |
| `appendMessagesToTextArea()` | `appendMessagesToTextArea()` | Agrega `synchronized(logLock)` para thread-safety |
| `disableButtons()` | `disableButtons()` | Sin cambios (se llama desde `Platform.runLater()`) |

#### 3.2 Vista FXML: `DemTxImagenesMinio.fxml`

**Proyecto:** `sendiMain`
**Ruta:** `src/main/resources/pe/gob/onpe/sendi/main/view/fxml/DemTxImagenesMinio.fxml`

Copia de `DemTxImagenesFTP.fxml` con estos cambios:
- `fx:controller` → `pe.gob.onpe.sendi.main.controller.DemTxImagenesRabbitMQController`
- **3 labels agregados** para contadores: `labelEnviados`, `labelErrores`, `labelPendientes`

```xml
<!-- Contadores acumulativos (entre progress bar y TextArea) -->
<HBox spacing="20" alignment="CENTER_LEFT">
    <Label text="Enviados:" styleClass="titulos_2"/>
    <Label fx:id="labelEnviados" text="0" styleClass="titulos_2"/>
    <Label text="Errores:" styleClass="titulos_2"/>
    <Label fx:id="labelErrores" text="0" styleClass="titulos_2" style="-fx-text-fill: red;"/>
    <Label text="Pendientes:" styleClass="titulos_2"/>
    <Label fx:id="labelPendientes" text="0" styleClass="titulos_2"/>
</HBox>
```

### 4. Archivos Existentes Modificados

#### 4.1 `pom.xml` — Dependencias Maven

**Ruta:** `sendiMain/pom.xml`

```xml
<!-- MinIO Java SDK (compatible con Java 8) -->
<dependency>
    <groupId>io.minio</groupId>
    <artifactId>minio</artifactId>
    <version>8.5.7</version>
</dependency>

<!-- RabbitMQ AMQP Client -->
<dependency>
    <groupId>com.rabbitmq</groupId>
    <artifactId>amqp-client</artifactId>
    <version>5.20.0</version>
    <exclusions>
        <exclusion>
            <groupId>org.slf4j</groupId>
            <artifactId>slf4j-api</artifactId>
        </exclusion>
    </exclusions>
</dependency>

<!-- JSON (Gson) -->
<dependency>
    <groupId>com.google.code.gson</groupId>
    <artifactId>gson</artifactId>
    <version>2.10.1</version>
</dependency>
```

> **IMPORTANTE — Exclusión de SLF4J:** El `amqp-client 5.20.0` trae SLF4J 2.x como dependencia transitiva, pero SIDEI ya usa SLF4J 1.x (con `slf4j-log4j12`). Sin la exclusión se produce `NoSuchMethodError: org.slf4j.helpers.MessageFormatter.format` al abrir la ventana. La exclusión fuerza que RabbitMQ use el SLF4J 1.x existente.

#### 4.2 `ConstantCommon.java` — Variables estáticas MinIO/RabbitMQ

**Ruta:** `sendiCommon/.../constant/ConstantCommon.java`

14 variables estáticas agregadas (se llenan en `MainSigmaController.setearParametrosGlobales()` al inicio):

```java
// --- MinIO ---
public static String MINIO_CONEXION_ENDPOINT;
public static String MINIO_CONEXION_ACCESS_KEY;
public static String MINIO_CONEXION_SECRET_KEY;
public static String MINIO_CONEXION_BUCKET;
public static int    MINIO_CONEXION_BATCH_SIZE;
public static int    MINIO_CONEXION_THREAD_POOL_SIZE;

// --- RabbitMQ ---
public static String RABBITMQ_CONEXION_HOST;
public static int    RABBITMQ_CONEXION_PORT;
public static String RABBITMQ_CONEXION_USERNAME;
public static String RABBITMQ_CONEXION_PASSWORD;
public static String RABBITMQ_CONEXION_QUEUE;
public static String RABBITMQ_CONEXION_EXCHANGE;
public static String RABBITMQ_CONEXION_ROUTING_KEY;
```

#### 4.3 `ConstantInicio.java` — Nombres de parámetros BD

**Ruta:** `sendiCommon/.../constant/ConstantInicio.java`

Constante de título de ventana:
```java
public static final String SENDI_NAME_TX_IMAGENES_RABBITMQ = "Transmisión de Imágenes MinIO + RabbitMQ";
```

14 constantes con los nombres de parámetros en la tabla PARAMETROS de Oracle:
```java
/*CONFIGURACION MINIO + RABBITMQ*/
public static final String PARAM_MINIO_ENDPOINT = "MINIO_ENDPOINT";
public static final String PARAM_MINIO_ACCESS_KEY = "MINIO_ACCESS_KEY";
public static final String PARAM_MINIO_SECRET_KEY = "MINIO_SECRET_KEY";
public static final String PARAM_MINIO_BUCKET = "MINIO_BUCKET";
public static final String PARAM_MINIO_BATCH_SIZE = "MINIO_BATCH_SIZE";
public static final String PARAM_MINIO_THREAD_POOL_SIZE = "MINIO_THREAD_POOL_SIZE";
public static final String PARAM_MINIO_PRODUCER_NAME = "MINIO_PRODUCER_NAME";
public static final String PARAM_RABBITMQ_HOST = "RABBITMQ_HOST";
public static final String PARAM_RABBITMQ_PORT = "RABBITMQ_PORT";
public static final String PARAM_RABBITMQ_USERNAME = "RABBITMQ_USERNAME";
public static final String PARAM_RABBITMQ_PASSWORD = "RABBITMQ_PASSWORD";
public static final String PARAM_RABBITMQ_QUEUE = "RABBITMQ_QUEUE";
public static final String PARAM_RABBITMQ_EXCHANGE = "RABBITMQ_EXCHANGE";
public static final String PARAM_RABBITMQ_ROUTING_KEY = "RABBITMQ_ROUTING_KEY";
```

#### 4.4 `MainSigmaController.java` — Carga de parámetros y opción de menú

**Ruta:** `sendiMain/.../controller/MainSigmaController.java`

**4.4.1 Método `setearParametrosGlobales()`** — Carga los 14 parámetros MinIO/RabbitMQ desde BD Oracle, usando el mismo patrón que los parámetros existentes (FTP, rutas, etc.):

```java
// Parametros MinIO
Parametros pMinioEndpoint = listaParametros.stream()
    .filter(p -> p.getNombreParam().equals(PARAM_MINIO_ENDPOINT))
    .findAny().orElse(null);
if (pMinioEndpoint != null) {
    MINIO_CONEXION_ENDPOINT = pMinioEndpoint.getValorParam();
}
// ... mismo patrón para los 13 restantes
// Para int: Integer.parseInt(p.getValorParam())
```

**4.4.2 Método `opcionTxImagenesMinio()`** — Abre la ventana del nuevo controller:

```java
public void opcionTxImagenesMinio() throws Exception {
    Object controllerPadre;
    Class obj = DemTxImagenesRabbitMQController.class;
    String controllerName = DemTxImagenesRabbitMQController.class.toString();

    Stage flag = verificaOpcion(controllerName, obj);
    if (flag != null) {
        if (flag.isShowing()) {
            flag.requestFocus();
            return;
        } else {
            controllerPadre = context.getBean(obj);
            mapBeans.put(controllerName, controllerPadre);
            DemTxImagenesRabbitMQController txController =
                    (DemTxImagenesRabbitMQController) controllerPadre;
            txController.setMainStage(mainStage);
            txController.init();
        }
    }
}
```

#### 4.5 `SigmaControllerFactory.java` — Bean del controller

**Ruta:** `sendiMain/.../SigmaControllerFactory.java`

```java
@Bean
@Scope(value = "prototype")
public DemTxImagenesRabbitMQController demTxImagenesRabbitMQController() {
    return loadController("view/fxml/DemTxImagenesMinio.fxml");
}
```

#### 4.6 `UsuarioApi.java` — SIN CAMBIOS

**NO se modificó.** Los parámetros MinIO/RabbitMQ NO van en `UsuarioApi` porque son parámetros de infraestructura, no credenciales de usuario. Se cargan desde la tabla PARAMETROS de Oracle.

#### 4.7 `LoginController.java` — SIN CAMBIOS

**NO se modificó.** La decodificación de parámetros MinIO/RabbitMQ no se hace aquí. Se hace en `MainSigmaController.setearParametrosGlobales()`.

### 5. Carga de Parámetros — Flujo correcto (desde BD Oracle)

**IMPORTANTE:** A diferencia de las credenciales FTP (que vienen de la API de autenticación vía `UsuarioApi`), los parámetros MinIO/RabbitMQ se cargan desde la **tabla PARAMETROS** de Oracle BD, usando el procedimiento `PKG_CONFI_PARAMETROS.sp_lista_parametros`.

```
┌─ Flujo de carga de parámetros ──────────────────────────────────────────┐
│                                                                          │
│  BD Oracle (tabla PARAMETROS)                                            │
│    ├── MINIO_ENDPOINT = "http://192.168.48.201:9000"                     │
│    ├── MINIO_ACCESS_KEY = "admin"                                        │
│    ├── ... (14 registros)                                                │
│    └── RABBITMQ_ROUTING_KEY = "pdf"                                      │
│          │                                                               │
│          ▼                                                               │
│  PKG_CONFI_PARAMETROS.sp_lista_parametros                                │
│          │                                                               │
│          ▼                                                               │
│  ParametrosDAOImpl → ParametrosServiceImpl → ParametrosServiceBundleImpl │
│          │                                                               │
│          ▼                                                               │
│  MainSigmaController.setearParametrosGlobales()                          │
│    listaParametros.stream()                                              │
│      .filter(p -> p.getNombreParam().equals("MINIO_ENDPOINT"))           │
│      .findAny()                                                          │
│    MINIO_CONEXION_ENDPOINT = p.getValorParam();                          │
│          │                                                               │
│          ▼                                                               │
│  ConstantCommon (variables estáticas globales)                            │
│          │                                                               │
│          ▼                                                               │
│  DemTxImagenesRabbitMQController (constructor)                           │
│    this.minioEndpoint = MINIO_CONEXION_ENDPOINT;                         │
│    this.rabbitHost = RABBITMQ_CONEXION_HOST;                             │
│    ...                                                                   │
└──────────────────────────────────────────────────────────────────────────┘
```

**¿Por qué BD y no UsuarioApi?**

| Tipo de parámetro | Fuente | Razón |
|---|---|---|
| Credenciales FTP (user, pass, port, server) | `UsuarioApi` → `LoginController` | Son **por usuario/consulado** — cada usuario puede tener FTP diferente |
| Parámetros MinIO/RabbitMQ (endpoint, bucket, queue) | BD tabla PARAMETROS → `MainSigmaController` | Son **de infraestructura** — mismos para todos los usuarios del sistema |

### 6. Prerequisito BD — Insertar parámetros en Oracle

Antes del despliegue, insertar los 14 registros en la tabla `PARAMETROS`:

```sql
INSERT INTO PARAMETROS (NOMBREPARAM, VALORPARAM, DESCPARAM)
VALUES ('MINIO_ENDPOINT', 'http://192.168.48.201:9000', 'Endpoint del servidor MinIO');

INSERT INTO PARAMETROS (NOMBREPARAM, VALORPARAM, DESCPARAM)
VALUES ('MINIO_ACCESS_KEY', 'admin', 'Access key de MinIO');

INSERT INTO PARAMETROS (NOMBREPARAM, VALORPARAM, DESCPARAM)
VALUES ('MINIO_SECRET_KEY', 'admin123', 'Secret key de MinIO');

INSERT INTO PARAMETROS (NOMBREPARAM, VALORPARAM, DESCPARAM)
VALUES ('MINIO_BUCKET', 'pdf', 'Nombre del bucket en MinIO');

INSERT INTO PARAMETROS (NOMBREPARAM, VALORPARAM, DESCPARAM)
VALUES ('MINIO_BATCH_SIZE', '20', 'Cantidad maxima de archivos por ciclo');

INSERT INTO PARAMETROS (NOMBREPARAM, VALORPARAM, DESCPARAM)
VALUES ('MINIO_THREAD_POOL_SIZE', '4', 'Cantidad de hilos paralelos para envio');

INSERT INTO PARAMETROS (NOMBREPARAM, VALORPARAM, DESCPARAM)
VALUES ('MINIO_PRODUCER_NAME', 'SIDEI_PRODUCTOR', 'Nombre identificador del productor');

INSERT INTO PARAMETROS (NOMBREPARAM, VALORPARAM, DESCPARAM)
VALUES ('RABBITMQ_HOST', '192.168.48.201', 'Host del servidor RabbitMQ');

INSERT INTO PARAMETROS (NOMBREPARAM, VALORPARAM, DESCPARAM)
VALUES ('RABBITMQ_PORT', '5672', 'Puerto AMQP de RabbitMQ');

INSERT INTO PARAMETROS (NOMBREPARAM, VALORPARAM, DESCPARAM)
VALUES ('RABBITMQ_USERNAME', 'admin', 'Usuario de RabbitMQ');

INSERT INTO PARAMETROS (NOMBREPARAM, VALORPARAM, DESCPARAM)
VALUES ('RABBITMQ_PASSWORD', 'admin123', 'Password de RabbitMQ');

INSERT INTO PARAMETROS (NOMBREPARAM, VALORPARAM, DESCPARAM)
VALUES ('RABBITMQ_QUEUE', 'QPDF', 'Nombre de la cola RabbitMQ');

INSERT INTO PARAMETROS (NOMBREPARAM, VALORPARAM, DESCPARAM)
VALUES ('RABBITMQ_EXCHANGE', 'XPDF', 'Nombre del exchange RabbitMQ');

INSERT INTO PARAMETROS (NOMBREPARAM, VALORPARAM, DESCPARAM)
VALUES ('RABBITMQ_ROUTING_KEY', 'pdf', 'Routing key para el binding exchange-cola');

COMMIT;
```

> **Nota para Calidad/Producción:** Ajustar los valores de ENDPOINT, HOST, ACCESS_KEY, SECRET_KEY, USERNAME y PASSWORD según el ambiente correspondiente.

### 7. Flujo Completo de Ejecución

```
┌─ Usuario ──────────────────────────────────────────────────────────────┐
│                                                                         │
│  1. Login → LoginController valida usuario via API REST                  │
│     → MainSigmaController.setearParametrosGlobales()                    │
│     → Carga 14 parámetros MinIO/RabbitMQ desde BD → ConstantCommon      │
│                                                                         │
│  2. Menú → Click "Transmisión MinIO + RabbitMQ"                         │
│     → opcionTxImagenesMinio()                                           │
│     → context.getBean(DemTxImagenesRabbitMQController.class)            │
│     → SigmaControllerFactory.loadController("DemTxImagenesMinio.fxml")  │
│     → Constructor: crea MinioClient + RabbitMQ Connection               │
│     → controller.init() → crea Stage, muestra ventana                   │
│     → Contadores: Enviados=0, Errores=0, Pendientes=0                   │
│                                                                         │
│  3. Timer automático (cada 30 seg, configurable en UI):                 │
│     → executeTask() loop en hilo background                             │
│     → transmitir() → WorkerMinio() Task                                 │
│     (también se puede forzar con botón TRANSMITIR)                      │
│                                                                         │
│  4. WorkerMinio Task (procesamiento paralelo):                          │
│     a. cargarRutaImagenes(color):                                       │
│        - Lista hasta batchSize PDFs del directorio                      │
│        - Filtra duplicados con archivosEnProceso                        │
│     b. procesarFilesParallel() → ExecutorService(threadPoolSize hilos): │
│        ┌────────────────────────────────────────────────────┐           │
│        │ Hilo 1: procesarFile(archivo1)                      │           │
│        │   1. isComplete() — verifica estabilidad            │           │
│        │   2. byte[] = Files.readAllBytes(file)              │           │
│        │   3. checksum = sha256Hex(bytes)                    │           │
│        │   4. minioClient.putObject(bucket, file, bytes)     │           │
│        │   5. channel = connection.createChannel()           │           │
│        │   6. channel.basicPublish(exchange, routingKey,     │           │
│        │      JSON {messageId, filename, checksum,           │           │
│        │            sizeBytes, timestamp, producer})          │           │
│        │   7. Files.move(file → W:\Enviadas\{color}\)        │           │
│        │   8. synchronized(dbLock) {                          │           │
│        │        actualizarEstadoTransmitida(mesa,copia,color) │           │
│        │      }                                               │           │
│        │   9. contadorEnviados++ → updateCounters()           │           │
│        │  10. updateProgress(done, total)                     │           │
│        │  11. channel.close()                                 │           │
│        ├────────────────────────────────────────────────────┤           │
│        │ Hilo 2-4: (mismo flujo en paralelo)                  │           │
│        │         ↓ (al terminar, toma el siguiente archivo)   │           │
│        └────────────────────────────────────────────────────┘           │
│     c. f.get() por cada Future → espera que todos terminen              │
│     d. awaitTermination(5 min) → red de seguridad                       │
│     e. isRunning = false → permite siguiente ciclo                      │
│                                                                         │
│  5. Click PAUSAR → isPaused = true → no ejecuta transmitir()            │
│     Click CONTINUAR → isPaused = false → reanuda                        │
│     (contadores Enviados/Errores persisten, NO se resetean)             │
│                                                                         │
│  6. Click CERRAR (solo si no hay proceso activo):                       │
│     → executorTimer.shutdownNow()                                       │
│     → rabbitConnection.close() (cierra todos los canales)               │
│     → stage.close()                                                     │
└─────────────────────────────────────────────────────────────────────────┘
```

### 8. Consideraciones Técnicas

#### 8.1 Compatibilidad Java 8 (1.8.0_45)

- **No usar**: `List.of()`, `Map.of()`, `Stream.toList()`, `var`, records, text blocks, `HexFormat`
- **SHA-256**: `String.format("%02x", b)` en loop
- **Clases anónimas**: `new Runnable() { ... }` en lugar de lambdas
- **`Files.readAllBytes()`**: Disponible desde Java 7, OK para Java 8
- Compilador target: `1.8`

#### 8.2 Conflicto SLF4J (CRÍTICO para despliegue)

El `amqp-client 5.20.0` trae SLF4J 2.x. SIDEI usa SLF4J 1.x. Sin la exclusión en el pom.xml:

```
NoSuchMethodError: org.slf4j.helpers.MessageFormatter.format(...)
```

**Solución aplicada:** Exclusión de `slf4j-api` en la dependencia `amqp-client`. Ver sección 4.1.

#### 8.3 Thread-Safety en JavaFX (CRÍTICO)

El controller FTP original tiene un bug: `disableButtons()` y operaciones de binding se llaman desde hilos background, causando `IllegalStateException: Not on FX application thread`.

**Corrección aplicada en el nuevo controller:**
- `transmitir()`: Toda operación UI (`disableButtons`, `unbind`, `bind`, `addListener`) envuelta en `Platform.runLater()`
- `WorkerMinio` finally: `disableButtons(false)` envuelto en `Platform.runLater()`
- `updateCounters()`: Envuelto en `Platform.runLater()`

#### 8.4 Canales RabbitMQ (un canal por hilo)

Los canales de RabbitMQ **no son thread-safe**. Cada hilo del pool crea su propio canal:

```
Connection (compartida, thread-safe, persistente)
  ├── Channel (hilo 1) → publish → close
  ├── Channel (hilo 2) → publish → close
  ├── Channel (hilo 3) → publish → close
  └── Channel (hilo 4) → publish → close
```

- La `Connection` se crea en el constructor y se cierra en `btnCerrarAction()`
- Cada `Channel` se crea al inicio de `procesarFile()` y se cierra en su `finally`
- Un canal temporal en el constructor declara topología (exchange + queue + bind)

#### 8.5 Reconexión y Resiliencia

- `ConnectionFactory.setAutomaticRecoveryEnabled(true)` — reconexión automática RabbitMQ
- `ConnectionFactory.setNetworkRecoveryInterval(5000)` — reintento cada 5 segundos
- Si MinIO falla al subir → error en log, archivo NO se mueve ni se actualiza BD
- Si RabbitMQ falla al publicar → error en log, archivo NO se mueve ni se actualiza BD
- **Operaciones atómicas**: solo se mueve y actualiza BD si TODOS los pasos anteriores fueron exitosos

#### 8.6 Contadores

| Contador | Tipo | Comportamiento |
|---|---|---|
| **Enviados** | `AtomicInteger` | Se incrementa por archivo enviado exitosamente. Acumulativo en sesión |
| **Errores** | `AtomicInteger` | Se incrementa por archivo con error. Acumulativo en sesión |
| **Pendientes** | Calculado | `total_batch - completados`. Se actualiza por cada archivo que termina |

- **PAUSAR/CONTINUAR**: Contadores Enviados y Errores **no se resetean**
- **Cerrar y reabrir ventana**: Nueva instancia → contadores en 0

### 9. Resumen de Archivos Modificados

| Acción | Proyecto | Archivo | Descripción |
|---|---|---|---|
| **CREAR** | sendiMain | `DemTxImagenesRabbitMQController.java` | Controller con MinIO+RabbitMQ, paralelo, SHA-256 |
| **CREAR** | sendiMain | `DemTxImagenesMinio.fxml` | Vista FXML clon del FTP + contadores |
| **MODIFICAR** | sendiMain | `SigmaControllerFactory.java` | Bean `demTxImagenesRabbitMQController()` |
| **MODIFICAR** | sendiMain | `MainSigmaController.java` | `opcionTxImagenesMinio()` + 14 params en `setearParametrosGlobales()` |
| **MODIFICAR** | sendiMain | `pom.xml` | Dependencias: minio, amqp-client (con exclusión SLF4J), gson |
| **MODIFICAR** | sendiCommon | `ConstantInicio.java` | `SENDI_NAME_TX_IMAGENES_RABBITMQ` + 14 constantes `PARAM_*` |
| **MODIFICAR** | sendiCommon | `ConstantCommon.java` | 14 variables estáticas `MINIO_CONEXION_*`, `RABBITMQ_CONEXION_*` |
| **SIN CAMBIOS** | sendiDomain | `UsuarioApi.java` | No se modificó — params van por BD, no por API |
| **SIN CAMBIOS** | sendiMain | `LoginController.java` | No se modificó — params se cargan en MainSigmaController |
| **BD ORACLE** | — | tabla PARAMETROS | Insertar 14 registros (ver sección 6) |

### 10. Guía de Despliegue — Pase a Calidad y Producción

#### 10.1 Pre-requisitos de infraestructura

| Servicio | Calidad | Producción | Verificación |
|---|---|---|---|
| MinIO | `http://{IP_CAL}:9000` | `http://{IP_PROD}:9000` | Bucket `pdf` creado |
| RabbitMQ | `{IP_CAL}:5672` | `{IP_PROD}:5672` | Exchange `XPDF`, cola `QPDF`, binding con routing key `pdf` |
| Oracle BD | Tabla PARAMETROS | Tabla PARAMETROS | 14 registros insertados |

#### 10.2 Pasos de despliegue

1. **Insertar parámetros en BD** (ver sección 6)
   - Ajustar IP, credenciales y nombres según el ambiente
   - Verificar con: `SELECT * FROM PARAMETROS WHERE NOMBREPARAM LIKE 'MINIO%' OR NOMBREPARAM LIKE 'RABBITMQ%'`

2. **Compilar módulos** (en orden de dependencia):
   ```cmd
   cd sendiCommon && mvn clean install
   cd sendiDomain && mvn clean install
   cd sendiMain && mvn clean package
   ```

3. **Desplegar sendiMain** — reemplazar JAR/WAR en el servidor de aplicaciones

4. **Verificar en la aplicación:**
   - Login → Menú → opción "Transmisión MinIO + RabbitMQ"
   - La ventana debe abrirse sin errores en el log
   - Verificar que los parámetros se cargaron: el log debe mostrar "Conectado a MinIO: {endpoint} | RabbitMQ: {host}"

5. **Verificar en consolas de administración:**
   - RabbitMQ Management (`http://{IP}:15672`): exchange `XPDF` y cola `QPDF` deben existir
   - MinIO Console (`http://{IP}:9001`): bucket `pdf` debe existir

#### 10.3 Troubleshooting

| Error | Causa | Solución |
|---|---|---|
| `NoSuchMethodError: MessageFormatter.format` | Conflicto SLF4J 1.x vs 2.x | Verificar exclusión de `slf4j-api` en `amqp-client` del pom.xml |
| `IllegalStateException: Not on FX application thread` | Operación UI desde hilo background | Verificar que se use la versión corregida del controller |
| `Connection refused` al abrir ventana | MinIO o RabbitMQ no accesible | Verificar IP/puerto en tabla PARAMETROS y conectividad de red |
| Parámetros vacíos (null/0) | No se insertaron registros en BD | Ejecutar los 14 INSERTs de la sección 6 |
| `BucketNotFoundException` | Bucket no existe en MinIO | El constructor lo crea automáticamente, verificar credenciales |

### 11. Verificación Funcional

1. **Compilar** `sendiCommon`, `sendiDomain`, `sendiMain` sin errores
2. **Abrir SIDEI** → menú → opción "Transmisión MinIO + RabbitMQ"
3. **Ventana se abre** con título, botones, progress bar, log, contadores en 0
4. **Copiar PDFs** a `W:\Calidad1\{color}\`
5. **Esperar 30s** (o click TRANSMITIR) → log muestra `[SENT]` en paralelo, contadores se actualizan
6. **Verificar en RabbitMQ Management** (`http://{IP}:15672`) que mensajes aparecen en QPDF
7. **Verificar en MinIO Console** (`http://{IP}:9001`) que PDFs están en bucket `pdf`
8. **Verificar BD** — estados actualizados con `actualizarEstadoTransmitida()`
9. **Click PAUSAR** → transmisión se detiene. Click CONTINUAR → reanuda con contadores acumulados
10. **Click CERRAR** → conexión RabbitMQ se cierra, ventana se cierra sin errores
14. **Levantar consumidor** (suiteTransmisionRecepcion) → verificar que descarga los archivos y valida SHA-256
