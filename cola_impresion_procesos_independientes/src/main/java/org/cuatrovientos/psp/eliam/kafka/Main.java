package org.cuatrovientos.psp.eliam.kafka;

import java.nio.file.Files;
import java.nio.file.Path;
import java.nio.file.Paths;
import java.io.File;
import java.io.IOException;
import java.util.stream.Stream;

import org.cuatrovientos.psp.eliam.kafka.consumer.BWPrinter;
import org.cuatrovientos.psp.eliam.kafka.consumer.ColorPrinter;
import org.cuatrovientos.psp.eliam.kafka.consumer.PrinterConsumer;
import org.cuatrovientos.psp.eliam.kafka.model.PrintRequest;
import org.cuatrovientos.psp.eliam.kafka.producer.DispatcherService;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.util.ArrayList;
import java.util.List;
import java.util.Random;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;

public class Main {
    private static final Logger logger = LoggerFactory.getLogger(Main.class);

    public static void main(String[] args) {
        logger.info("=== INICIANDO SISTEMA DE IMPRESIÓN PROCESOS INDEPENDIENTES ===");

        // Iniciar Consumidores (Impresoras)
        List<PrinterConsumer> printers = new ArrayList<>();
        ExecutorService executor = Executors.newCachedThreadPool();

        // Impresoras B/N
        for (int i = 1; i <= 3; i++) {
            BWPrinter bw = new BWPrinter("BN-0" + i);
            printers.add(bw);
            executor.submit(bw);
        }

        // Impresoras Color
        for (int i = 1; i <= 2; i++) {
            ColorPrinter color = new ColorPrinter("COLOR-0" + i);
            printers.add(color);
            executor.submit(color);
        }

        // Delay para asegurar que los consumidores arrancan
        sleep(2000);

        // Simulación de Empleados (Productores)
        DispatcherService dispatcher = new DispatcherService();
        String[] empleados = { "Carlos Andrés", "Jarol ROnal", "García Mendorza", "Lucas Pato", "Rigoberto Vargas" };

        // Obtener lista de archivos de ejemplo
        String currentPath = System.getProperty("user.dir");
        logger.info("Directorio de trabajo actual: {}", currentPath);

        File folder = new File("documentos_ejemplo");
        if (!folder.exists()) {
            // Intento de fallback para cuando se ejecuta desde el IDE en subcarpeta
            folder = new File("cola_impresion_procesos_independientes/documentos_ejemplo");
        }

        logger.info("Buscando archivos en: {}", folder.getAbsolutePath());

        File[] listOfFiles = folder.listFiles();

        if (listOfFiles == null || listOfFiles.length == 0) {
            logger.error("ERROR CRÍTICO: No se encontraron archivos en '{}'.", folder.getAbsolutePath());
            logger.error("Asegúrate de ejecutar el programa desde la raíz del proyecto o que la carpeta exista.");
            throw new RuntimeException(
                    "No se encontraron los archivos de ejemplo (.txt). La simulación requiere estos archivos.");
        } else {
            logger.info("Se encontraron {} archivos para procesar.", listOfFiles.length);
            for (File f : listOfFiles) {
                logger.info(" -> {}", f.getName());
            }
        }

        logger.info("--- INICIANDO SIMULACIÓN DE ENVÍOS CON ARCHIVOS REALES ---");

        // Enviar 10 trabajos aleatorios
        for (int i = 0; i < 10; i++) {
            String sender = empleados[new Random().nextInt(empleados.length)];
            String tipo = (Math.random() > 0.6) ? "Color" : "B/N"; // 40% color, 60% BN

            // Elegir archivo aleatorio
            File randomFile = listOfFiles[new Random().nextInt(listOfFiles.length)];
            String titulo = randomFile.getName().replace(".txt", "");
            String contenido = "";

            try {
                contenido = Files.readString(randomFile.toPath());
            } catch (IOException e) {
                logger.error("Error leyendo archivo " + randomFile.getName(), e);
                continue; // Si falla la lectura, se salta este documento
            }

            PrintRequest request = new PrintRequest(titulo, contenido, tipo, sender);

            logger.info("Empleado {} enviando '{}' ({})", sender, titulo, tipo);
            dispatcher.dispatch(request);

            sleep(500); // Pequeña pausa entre envíos
        }

        // 3. Cierre ordenado
        sleep(5000); // Esperar a que terminen de imprimir
        logger.info("--- APAGANDO SISTEMA ---");

        dispatcher.close();
        for (PrinterConsumer printer : printers) {
            printer.shutdown();
        }
        executor.shutdownNow();
        logger.info("Sistema finalizado.");
    }

    private static void sleep(long ms) {
        try {
            Thread.sleep(ms);
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
        }
    }
}