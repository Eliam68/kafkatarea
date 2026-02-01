package org.cuatrovientos.psp.eliam.kafka.consumer;

import com.google.gson.Gson;
import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.apache.kafka.clients.consumer.ConsumerRecords;
import org.apache.kafka.clients.consumer.KafkaConsumer;
import org.cuatrovientos.psp.eliam.kafka.model.ProcessedJob;
import org.cuatrovientos.psp.eliam.kafka.util.KafkaConfig;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.io.File;
import java.io.FileWriter;
import java.io.IOException;
import java.time.Duration;
import java.util.Collections;

public abstract class PrinterConsumer implements Runnable {
    protected final Logger logger = LoggerFactory.getLogger(getClass());
    protected final String printerId;
    protected final String topic;
    protected final KafkaConsumer<String, String> consumer;
    protected final Gson gson;
    protected final String outputFolder;
    private volatile boolean running = true;

    public PrinterConsumer(String printerId, String groupId, String topic, String folderName) {
        this.printerId = printerId;
        this.topic = topic;
        this.outputFolder = "sistema_ficheros/impresoras/" + folderName + "/" + printerId;

        this.gson = new Gson();
        this.consumer = new KafkaConsumer<>(KafkaConfig.getConsumerProps(groupId));
        this.consumer.subscribe(Collections.singletonList(topic));

        // Crear carpeta de salida
        new File(this.outputFolder).mkdirs();
    }

    @Override
    public void run() {
        System.out.println("IMPRESORA INICIADA [" + printerId + "] - Escuchando " + topic);
        try {
            while (running) {
                // Polling de 1 segundo
                ConsumerRecords<String, String> records = consumer.poll(Duration.ofMillis(1000));

                for (ConsumerRecord<String, String> record : records) {
                    processRecord(record);
                }
            }
        } catch (org.apache.kafka.common.errors.WakeupException | org.apache.kafka.common.errors.InterruptException e) {
            // Se ignoran errores de interrupción durante el apagado
        } catch (Exception e) {
            System.err.println("Error en impresora " + printerId + ": " + e.getMessage());
            e.printStackTrace();
        } finally {
            try {
                consumer.close();
            } catch (Exception e) {
                // Ignorar errores al cerrar
            }
            System.out.println("Impresora " + printerId + " apagada.");
        }
    }

    private void processRecord(ConsumerRecord<String, String> record) {
        try {
            String jsonJob = record.value();
            ProcessedJob job = gson.fromJson(jsonJob, ProcessedJob.class);

            System.out.println("[" + printerId + "] IMPRIMIENDO Trabajo '" + job.getTitulo() + "' ("
                    + job.getTotalPaginas() + " pgs)");

            // Simular impresión guardando en disco
            savePrintJob(job);

            // Simular tiempo de impresión (algo aleatorio)
            Thread.sleep(500);

        } catch (Exception e) {
            logger.error("Error procesando trabajo", e);
        }
    }

    private void savePrintJob(ProcessedJob job) {
        File file = new File(outputFolder, job.getId() + ".txt");
        try (FileWriter writer = new FileWriter(file)) {
            writer.write("TÍTULO: " + job.getTitulo() + "\n");
            writer.write("--------------------------------------------------\n");
            for (int i = 0; i < job.getPaginas().size(); i++) {
                writer.write("\n--- PÁGINA " + (i + 1) + " ---\n");
                writer.write(job.getPaginas().get(i) + "\n");
            }
        } catch (IOException e) {
            logger.error("No se pudo guardar la impresión física", e);
        }
    }

    public void shutdown() {
        this.running = false;
    }
}
