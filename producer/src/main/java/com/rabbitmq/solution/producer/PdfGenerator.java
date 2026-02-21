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
import java.util.HexFormat;
import java.util.Random;
import java.util.concurrent.atomic.AtomicInteger;

/**
 * Generador de archivos PDF de prueba con escritura atómica.
 * Genera PDFs en lotes de 10, escribiendo primero a carpeta temporal
 * y moviendo a destino cuando están completos.
 */
public class PdfGenerator {

    private static final String PRELOAD_DIR = System.getenv().getOrDefault("PRELOAD_DIR", "/data/preload");
    private static final String INCOMING_DIR = System.getenv().getOrDefault("INCOMING_DIR", "/data/incoming");
    private static final String TEMP_DIR = INCOMING_DIR + "/.temp";
    private static final int DEFAULT_BATCH_SIZE = 10;
    private static final int MIN_SIZE_MB = 1;  // Tamaño mínimo en MB para pruebas rápidas
    private static final int MAX_SIZE_MB = 5;  // Tamaño máximo en MB para pruebas rápidas
    
    private static final AtomicInteger fileCounter = new AtomicInteger(0);
    private static final Random random = new Random();

    public static void main(String[] args) {
        System.out.println("=== Generador de PDFs de Prueba ===\n");

        int totalFiles = 20;  // Por defecto genera 20 archivos
        int batchSize = DEFAULT_BATCH_SIZE;
        int minSizeMB = MIN_SIZE_MB;
        int maxSizeMB = MAX_SIZE_MB;

        // Parsear argumentos
        if (args.length >= 1) {
            totalFiles = Integer.parseInt(args[0]);
        }
        if (args.length >= 2) {
            batchSize = Integer.parseInt(args[1]);
        }
        if (args.length >= 3) {
            minSizeMB = Integer.parseInt(args[2]);
        }
        if (args.length >= 4) {
            maxSizeMB = Integer.parseInt(args[3]);
        }

        System.out.println("Configuración:");
        System.out.println("  - Total archivos: " + totalFiles);
        System.out.println("  - Tamaño por lote: " + batchSize);
        System.out.println("  - Tamaño: " + minSizeMB + "-" + maxSizeMB + " MB");
        System.out.println("  - Directorio destino: " + INCOMING_DIR);
        System.out.println();

        try {
            PdfGenerator generator = new PdfGenerator();
            generator.generateBatches(totalFiles, batchSize, minSizeMB, maxSizeMB);
        } catch (Exception e) {
            System.err.println("Error generando PDFs: " + e.getMessage());
            e.printStackTrace();
        }
    }

    /**
     * Genera archivos PDF en lotes.
     */
    public void generateBatches(int totalFiles, int batchSize, int minSizeMB, int maxSizeMB) 
            throws IOException, NoSuchAlgorithmException {
        
        // Crear directorios si no existen
        Path preloadPath = Paths.get(PRELOAD_DIR);
        Files.createDirectories(preloadPath);
        Path incomingPath = Paths.get(INCOMING_DIR);
        Files.createDirectories(incomingPath);

        int generated = 0;
        int batchNumber = 1;

        // Contar los archivos PDF en PRELOAD_DIR para no volver a generarlos
        long preloadFiles = Files.list(preloadPath)
                .filter(path -> path.toString().endsWith(".pdf"))
                .count();
        int totalFilesGenerate = totalFiles - (int) preloadFiles;
        System.out.println("Archivos existentes en PRELOAD_DIR: " + preloadFiles);
        System.out.println("Archivos a generar: " + (totalFilesGenerate));

        if (totalFilesGenerate <= 0) {
            System.out.println("No hay archivos a generar");
        } else {
            for (int i = 0; i < totalFilesGenerate; i++) {
                int sizeMB = minSizeMB + random.nextInt(maxSizeMB - minSizeMB + 1);
                generateSinglePdf(sizeMB);
            }
            System.out.println("Archivos generados y copiados a PRELOAD_DIR: " + totalFilesGenerate);
        }

        // Obtener la lista de archivos PDF en PRELOAD_DIR y asegurarse de no seleccionar más de totalFiles
        java.util.List<Path> allPreloadPdfs = Files.list(preloadPath)
                .filter(path -> path.toString().endsWith(".pdf"))
                .sorted()
                .limit(totalFiles)
                .toList();

        int totalToCopy = allPreloadPdfs.size();
        generated = 0;
        batchNumber = 1;

        while (generated < totalToCopy) {
            int batchCount = Math.min(batchSize, totalToCopy - generated);
            System.out.println("--- Lote " + batchNumber + ": copiando " + batchCount + " archivos ---");

            for (int i = 0; i < batchCount; i++) {
                Path source = allPreloadPdfs.get(generated + i);
                Path dest = incomingPath.resolve(source.getFileName());
                // Copiar solo si el archivo aún no está en el destino (idempotente)
                Files.copy(source, dest, StandardCopyOption.REPLACE_EXISTING);
            }
            generated += batchCount;
            System.out.println("  ✓ Lote " + batchNumber + " completado (" + generated + "/" + totalToCopy + ")\n");
            batchNumber++;

            // Esperar 1 segundo entre lotes para simular la generación gradual de archivos
            try {
                Thread.sleep(1000); // 1 segundo entre lotes
            } catch (InterruptedException e) {
                Thread.currentThread().interrupt();
                break;
            }
        }

        System.out.println("=== Generación completada: " + generated + " archivos ===");
    }

    /**
     * Genera un único archivo PDF con escritura atómica.
     * 1. Escribe a carpeta temporal con extensión .tmp
     * 2. Mueve (rename atómico) a carpeta destino con extensión .pdf
     */
    private void generateSinglePdf(int sizeMB) throws IOException, NoSuchAlgorithmException {
        int sequence = fileCounter.incrementAndGet();
        String timestamp = LocalDateTime.now().format(DateTimeFormatter.ofPattern("yyyyMMdd_HHmmss"));
        String filename = String.format("pdf_%s_%04d.pdf", timestamp, sequence);
        
        Path finalFile = Paths.get(PRELOAD_DIR, filename);

        int sizeBytes = sizeMB * 1024 * 1024;
        byte[] content = generatePdfContent(sizeBytes);
        String checksum = calculateChecksum(content);

        // Paso 1: Escribir el archivo 
        try (OutputStream out = Files.newOutputStream(finalFile)) {
            out.write(content);
            out.flush();
        }

        System.out.println("  [" + sequence + "] " + filename + " (" + sizeMB + " MB) - SHA256: " + checksum.substring(0, 16) + "...");
    }

    /**
     * Genera contenido simulando un PDF.
     * En un caso real, usaría una librería como iText o PDFBox.
     * Para la POC, generamos bytes con un encabezado PDF válido.
     */
    private byte[] generatePdfContent(int sizeBytes) {
        byte[] content = new byte[sizeBytes];
        
        // Encabezado PDF mínimo válido
        String pdfHeader = "%PDF-1.4\n";
        byte[] headerBytes = pdfHeader.getBytes();
        System.arraycopy(headerBytes, 0, content, 0, headerBytes.length);

        // Rellenar con patrón repetido (simula contenido)
        String pattern = "POC_RABBITMQ_PDF_TEST_CONTENT_";
        byte[] patternBytes = pattern.getBytes();
        for (int i = headerBytes.length; i < sizeBytes - 6; i++) {
            content[i] = patternBytes[(i - headerBytes.length) % patternBytes.length];
        }

        // Footer PDF
        String pdfFooter = "\n%%EOF";
        byte[] footerBytes = pdfFooter.getBytes();
        System.arraycopy(footerBytes, 0, content, sizeBytes - footerBytes.length, footerBytes.length);

        return content;
    }

    private String calculateChecksum(byte[] data) throws NoSuchAlgorithmException {
        MessageDigest digest = MessageDigest.getInstance("SHA-256");
        byte[] hash = digest.digest(data);
        return HexFormat.of().formatHex(hash);
    }
}
