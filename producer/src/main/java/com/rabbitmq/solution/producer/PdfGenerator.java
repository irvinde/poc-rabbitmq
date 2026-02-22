package com.rabbitmq.solution.producer;

import java.io.IOException;
import java.io.OutputStream;
import java.nio.file.Files;
import java.nio.file.Path;
import java.nio.file.Paths;
import java.nio.file.StandardCopyOption;
import java.security.MessageDigest;
import java.security.NoSuchAlgorithmException;
import java.time.LocalDateTime;
import java.time.format.DateTimeFormatter;
import java.util.ArrayList;
import java.util.List;
import java.util.Random;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.stream.Stream;

/**
 * Generador de archivos PDF de prueba (Java 8).
 *
 * Genera archivos PDF sinteticos de tamano configurable y los copia
 * al directorio de entrada del productor para simular carga.
 *
 * Uso:
 *   java -jar producer.jar generate [totalArchivos] [tamanoLote] [minMB] [maxMB] [archivosXsegundo]
 *
 * Ejemplos:
 *   java -jar producer.jar generate 20 10 1 5 0    <- 20 archivos, sin pausa entre lotes
 *   java -jar producer.jar generate 50 5 5 10 2    <- 50 archivos, 2 archivos/segundo
 */
public class PdfGenerator {

    private static final String PRELOAD_DIR  = getenv("PRELOAD_DIR",  "W:/preload");
    private static final String INCOMING_DIR = getenv("INCOMING_DIR", "W:/origen");

    private static final AtomicInteger counter = new AtomicInteger(0);
    private static final Random        random  = new Random();

    public static void main(String[] args) {
        System.out.println("=== Generador de PDFs de Prueba ===");
        System.out.println();

        int totalFiles   = 20;
        int batchSize    = 10;
        int minSizeMB    = 1;
        int maxSizeMB    = 5;
        int filesPerSec  = 0;  // 0 = sin limite

        if (args.length >= 1) totalFiles  = Integer.parseInt(args[0]);
        if (args.length >= 2) batchSize   = Integer.parseInt(args[1]);
        if (args.length >= 3) minSizeMB   = Integer.parseInt(args[2]);
        if (args.length >= 4) maxSizeMB   = Integer.parseInt(args[3]);
        if (args.length >= 5) filesPerSec = Integer.parseInt(args[4]);

        System.out.println("  Total archivos  : " + totalFiles);
        System.out.println("  Tamano lote     : " + batchSize);
        System.out.println("  Tamano archivo  : " + minSizeMB + "-" + maxSizeMB + " MB");
        System.out.println("  Archivos/segundo: " + (filesPerSec == 0 ? "sin limite" : filesPerSec));
        System.out.println("  Destino         : " + INCOMING_DIR);
        System.out.println();

        try {
            new PdfGenerator().run(totalFiles, batchSize, minSizeMB, maxSizeMB, filesPerSec);
        } catch (Exception e) {
            System.err.println("Error generando PDFs: " + e.getMessage());
            e.printStackTrace();
        }
    }

    public void run(int totalFiles, int batchSize, int minSizeMB, int maxSizeMB, int filesPerSec)
            throws IOException, NoSuchAlgorithmException {

        Path preloadPath  = Paths.get(PRELOAD_DIR);
        Path incomingPath = Paths.get(INCOMING_DIR);
        Files.createDirectories(preloadPath);
        Files.createDirectories(incomingPath);

        // Contar PDFs ya existentes en preload
        List<Path> existingPdfs = listPdfs(preloadPath);
        int toGenerate = totalFiles - existingPdfs.size();

        System.out.println("PDFs en preload : " + existingPdfs.size());
        System.out.println("A generar       : " + Math.max(0, toGenerate));
        System.out.println();

        if (toGenerate > 0) {
            for (int i = 0; i < toGenerate; i++) {
                int sizeMB = minSizeMB + random.nextInt(maxSizeMB - minSizeMB + 1);
                generatePdf(sizeMB, preloadPath);
            }
        }

        // Lista final de PDFs disponibles (hasta totalFiles)
        List<Path> allPdfs = listPdfs(preloadPath);
        if (allPdfs.size() > totalFiles) {
            allPdfs = allPdfs.subList(0, totalFiles);
        }

        // Copiar en lotes al directorio de entrada
        int copied      = 0;
        int batchNum    = 1;
        long pauseMs    = (filesPerSec > 0) ? (1000L / filesPerSec) : 0;

        while (copied < allPdfs.size()) {
            int batchEnd = Math.min(copied + batchSize, allPdfs.size());
            System.out.println("--- Lote " + batchNum + ": copiando archivos "
                    + (copied + 1) + "-" + batchEnd + " ---");

            for (int i = copied; i < batchEnd; i++) {
                Path src  = allPdfs.get(i);
                Path dest = incomingPath.resolve(src.getFileName());
                Files.copy(src, dest, StandardCopyOption.REPLACE_EXISTING);
                System.out.println("  -> " + src.getFileName());

                if (pauseMs > 0) {
                    try { Thread.sleep(pauseMs); } catch (InterruptedException e) {
                        Thread.currentThread().interrupt();
                        return;
                    }
                }
            }

            copied = batchEnd;
            System.out.println("  Lote " + batchNum + " completado (" + copied + "/" + allPdfs.size() + ")");
            System.out.println();
            batchNum++;

            // Pausa de 1 segundo entre lotes (si no hay control por archivo)
            if (pauseMs == 0 && copied < allPdfs.size()) {
                try { Thread.sleep(1000); } catch (InterruptedException e) {
                    Thread.currentThread().interrupt();
                    return;
                }
            }
        }

        System.out.println("=== Generacion completada: " + copied + " archivos copiados ===");
    }

    // -------------------------------------------------------------------------

    private void generatePdf(int sizeMB, Path destDir)
            throws IOException, NoSuchAlgorithmException {
        int seq = counter.incrementAndGet();
        String ts       = LocalDateTime.now().format(DateTimeFormatter.ofPattern("yyyyMMdd_HHmmss"));
        String filename = String.format("pdf_%s_%04d.pdf", ts, seq);
        Path   target   = destDir.resolve(filename);

        byte[] content  = buildPdfContent(sizeMB * 1024 * 1024);
        String checksum = sha256Hex(content);

        try (OutputStream out = Files.newOutputStream(target)) {
            out.write(content);
            out.flush();
        }

        System.out.println("  [GEN] " + filename
                + " (" + sizeMB + " MB) sha256=" + checksum.substring(0, 16) + "...");
    }

    /**
     * Genera bytes que simulan un PDF minimo valido.
     */
    private byte[] buildPdfContent(int sizeBytes) {
        byte[] content = new byte[sizeBytes];

        byte[] header  = "%PDF-1.4\n".getBytes();
        byte[] footer  = "\n%%EOF".getBytes();
        byte[] pattern = "POC_MINIO_RABBITMQ_TEST_CONTENT_".getBytes();

        System.arraycopy(header, 0, content, 0, header.length);
        for (int i = header.length; i < sizeBytes - footer.length; i++) {
            content[i] = pattern[(i - header.length) % pattern.length];
        }
        System.arraycopy(footer, 0, content, sizeBytes - footer.length, footer.length);

        return content;
    }

    private String sha256Hex(byte[] data) throws NoSuchAlgorithmException {
        byte[] hash = MessageDigest.getInstance("SHA-256").digest(data);
        StringBuilder sb = new StringBuilder(64);
        for (byte b : hash) {
            sb.append(String.format("%02x", b));
        }
        return sb.toString();
    }

    /**
     * Lista todos los archivos .pdf en un directorio, ordenados por nombre.
     * Compatible con Java 8 (no usa toList()).
     */
    private List<Path> listPdfs(Path dir) throws IOException {
        List<Path> result = new ArrayList<Path>();
        Stream<Path> stream = Files.list(dir);
        try {
            for (Path p : (Iterable<Path>) stream::iterator) {
                if (p.toString().endsWith(".pdf")) {
                    result.add(p);
                }
            }
        } finally {
            stream.close();
        }
        java.util.Collections.sort(result);
        return result;
    }

    private static String getenv(String key, String defaultValue) {
        String v = System.getenv(key);
        return (v != null && !v.isEmpty()) ? v : defaultValue;
    }
}
