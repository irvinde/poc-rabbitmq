package com.rabbitmq.solution.consumer;

import java.io.*;
import java.nio.file.Files;
import java.nio.file.Path;
import java.nio.file.Paths;
import java.util.HashMap;
import java.util.Map;

/**
 * Compara los reportes del productor y consumidor para generar
 * un reporte final de integridad end-to-end.
 */
public class ReportComparator {

    private static final String REPORTS_DIR = getenv("REPORTS_DIR", "W:/reports");
    private static final String PRODUCER_REPORT = REPORTS_DIR + "/report_producer.csv";
    private static final String CONSUMER_REPORT = REPORTS_DIR + "/report_consumer.csv";
    private static final String FINAL_REPORT = REPORTS_DIR + "/report_final.csv";

    // Contadores de estadísticas
    private int totalSent = 0;
    private int totalReceived = 0;
    private int integrityOk = 0;
    private int integrityFail = 0;
    private int notReceived = 0;
    private int producerErrors = 0;

    public static void main(String[] args) {
        System.out.println("=== Comparador de Reportes de Integridad ===\n");

        try {
            ReportComparator comparator = new ReportComparator();
            comparator.compare();
        } catch (Exception e) {
            System.err.println("Error comparando reportes: " + e.getMessage());
            e.printStackTrace();
        }
    }

    public void compare() throws IOException {
        // Verificar que existen los reportes
        if (!Files.exists(Paths.get(PRODUCER_REPORT))) {
            System.err.println("No se encontró reporte del productor: " + PRODUCER_REPORT);
            return;
        }
        if (!Files.exists(Paths.get(CONSUMER_REPORT))) {
            System.err.println("No se encontró reporte del consumidor: " + CONSUMER_REPORT);
            return;
        }

        // Cargar reportes
        Map<String, ProducerEntry> producerEntries = loadProducerReport();
        Map<String, ConsumerEntry> consumerEntries = loadConsumerReport();

        System.out.println("Reportes cargados:");
        System.out.println("  - Productor: " + producerEntries.size() + " entradas");
        System.out.println("  - Consumidor: " + consumerEntries.size() + " entradas\n");

        // Generar reporte final
        generateFinalReport(producerEntries, consumerEntries);

        // Mostrar resumen
        printSummary();
    }

    /**
     * Carga el reporte del productor.
     */
    private Map<String, ProducerEntry> loadProducerReport() throws IOException {
        Map<String, ProducerEntry> entries = new HashMap<>();

        try (BufferedReader reader = new BufferedReader(new FileReader(PRODUCER_REPORT))) {
            String line;
            boolean header = true;

            while ((line = reader.readLine()) != null) {
                if (header) {
                    header = false;
                    continue;
                }

                String[] parts = line.split(",");
                if (parts.length >= 6) {
                    ProducerEntry entry = new ProducerEntry();
                    entry.messageId = parts[0];
                    entry.filename = parts[1];
                    entry.checksum = parts[2];
                    entry.sizeBytes = Long.parseLong(parts[3]);
                    entry.timestamp = parts[4];
                    entry.status = parts[5];

                    entries.put(entry.messageId, entry);
                }
            }
        }

        return entries;
    }

    /**
     * Carga el reporte del consumidor.
     */
    private Map<String, ConsumerEntry> loadConsumerReport() throws IOException {
        Map<String, ConsumerEntry> entries = new HashMap<>();

        try (BufferedReader reader = new BufferedReader(new FileReader(CONSUMER_REPORT))) {
            String line;
            boolean header = true;

            while ((line = reader.readLine()) != null) {
                if (header) {
                    header = false;
                    continue;
                }

                String[] parts = line.split(",");
                if (parts.length >= 7) {
                    ConsumerEntry entry = new ConsumerEntry();
                    entry.messageId = parts[0];
                    entry.filename = parts[1];
                    entry.expectedChecksum = parts[2];
                    entry.actualChecksum = parts[3];
                    entry.status = parts[4];
                    entry.savedPath = parts[5];
                    entry.timestamp = parts[6];

                    // Solo considerar la primera aparición (ignorar duplicados en consumer)
                    if (!entries.containsKey(entry.messageId)) {
                        entries.put(entry.messageId, entry);
                    }
                }
            }
        }

        return entries;
    }

    /**
     * Genera el reporte final comparando productor y consumidor.
     */
    private void generateFinalReport(Map<String, ProducerEntry> producerEntries,
                                     Map<String, ConsumerEntry> consumerEntries) throws IOException {

        try (PrintWriter writer = new PrintWriter(new FileWriter(FINAL_REPORT))) {
            // Encabezado
            writer.println("messageId,filename,producerChecksum,consumerChecksum,status,notes");

            // Comparar cada entrada del productor
            for (Map.Entry<String, ProducerEntry> entry : producerEntries.entrySet()) {
                String messageId = entry.getKey();
                ProducerEntry sent = entry.getValue();

                totalSent++;

                // Verificar si el productor tuvo error al enviar
                if (!"SENT".equals(sent.status)) {
                    producerErrors++;
                    writer.printf("%s,%s,%s,,%s,Producer error: %s%n",
                            messageId, sent.filename, sent.checksum, "PRODUCER_ERROR", sent.status);
                    continue;
                }

                // Buscar en el consumidor
                ConsumerEntry received = consumerEntries.get(messageId);

                if (received == null) {
                    // No fue recibido
                    notReceived++;
                    writer.printf("%s,%s,%s,,%s,No consumer entry found%n",
                            messageId, sent.filename, sent.checksum, "NOT_RECEIVED");
                } else {
                    totalReceived++;
                    
                    // Comparar checksums
                    if (sent.checksum.equals(received.actualChecksum)) {
                        integrityOk++;
                        writer.printf("%s,%s,%s,%s,%s,%n",
                                messageId, sent.filename, sent.checksum, 
                                received.actualChecksum, "INTEGRITY_OK");
                    } else {
                        integrityFail++;
                        writer.printf("%s,%s,%s,%s,%s,Checksum mismatch%n",
                                messageId, sent.filename, sent.checksum, 
                                received.actualChecksum, "INTEGRITY_FAIL");
                    }
                }
            }
        }

        System.out.println("✓ Reporte final generado: " + FINAL_REPORT + "\n");
    }

    /**
     * Imprime el resumen de la comparación.
     */
    private void printSummary() {
        System.out.println("╔════════════════════════════════════════════╗");
        System.out.println("║     REPORTE FINAL DE INTEGRIDAD            ║");
        System.out.println("╠════════════════════════════════════════════╣");
        System.out.printf("║  Total enviados:        %6d              ║%n", totalSent);
        System.out.printf("║  Errores de productor:  %6d              ║%n", producerErrors);
        System.out.printf("║  Total recibidos:       %6d              ║%n", totalReceived);
        System.out.printf("║  Integridad OK:         %6d              ║%n", integrityOk);
        System.out.printf("║  Integridad FAIL:       %6d              ║%n", integrityFail);
        System.out.printf("║  No recibidos:          %6d              ║%n", notReceived);
        System.out.println("╠════════════════════════════════════════════╣");

        if (totalSent > 0) {
            int successfullySent = totalSent - producerErrors;
            if (successfullySent > 0) {
                double successRate = (double) integrityOk / successfullySent * 100;
                System.out.printf("║  Tasa de éxito:         %6.2f%%            ║%n", successRate);
            }
        }

        System.out.println("╚════════════════════════════════════════════╝");

        // Resultado final
        System.out.println();
        if (integrityFail == 0 && notReceived == 0 && producerErrors == 0) {
            System.out.println("✓ RESULTADO: TODOS LOS ARCHIVOS TRANSFERIDOS CORRECTAMENTE");
            System.out.println("  La integridad end-to-end ha sido verificada exitosamente.");
        } else {
            System.out.println("✗ RESULTADO: SE DETECTARON PROBLEMAS");
            if (integrityFail > 0) {
                System.out.println("  - " + integrityFail + " archivos con integridad comprometida");
            }
            if (notReceived > 0) {
                System.out.println("  - " + notReceived + " archivos no fueron recibidos");
            }
            if (producerErrors > 0) {
                System.out.println("  - " + producerErrors + " archivos tuvieron errores al enviar");
            }
        }
    }

    private static String getenv(String key, String defaultValue) {
        String v = System.getenv(key);
        return (v != null && !v.isEmpty()) ? v : defaultValue;
    }

    // Clases internas para representar entradas de los reportes

    private static class ProducerEntry {
        String messageId;
        String filename;
        String checksum;
        long sizeBytes;
        String timestamp;
        String status;
    }

    private static class ConsumerEntry {
        String messageId;
        String filename;
        String expectedChecksum;
        String actualChecksum;
        String status;
        String savedPath;
        String timestamp;
    }
}
