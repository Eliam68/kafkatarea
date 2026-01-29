package org.cuatrovientos.psp.eliam.kafka.producer;

import com.google.gson.Gson;
import org.apache.kafka.clients.producer.KafkaProducer;
import org.apache.kafka.clients.producer.Producer;
import org.apache.kafka.clients.producer.ProducerRecord;
import org.cuatrovientos.psp.eliam.kafka.model.PrintRequest;
import org.cuatrovientos.psp.eliam.kafka.model.ProcessedJob;
import org.cuatrovientos.psp.eliam.kafka.util.DiskStorageService;
import org.cuatrovientos.psp.eliam.kafka.util.KafkaConfig;
import org.cuatrovientos.psp.eliam.kafka.util.TextPaginator;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.util.List;
import java.util.concurrent.CompletableFuture;

public class DispatcherService {
    private final Logger logger = LoggerFactory.getLogger(DispatcherService.class);
    private final Producer<String, String> kafkaProducer;
    private final Gson gson;
    private final DiskStorageService diskStorage;

    public DispatcherService() {
        // Inicializamos productor de Kafka y utilidades
        this.kafkaProducer = new KafkaProducer<>(KafkaConfig.getProducerProps());
        this.gson = new Gson();
        this.diskStorage = new DiskStorageService();
    }

    /**
     * Recibe una petición, y lanza dos procesos en paralelo:
     * 1. Guardar en disco (Backup)
     * 2. Transformar y enviar a Kafka (Impresión)
     */
    public void dispatch(PrintRequest request) {
        logger.info("PROCESANDO solicitud de: {}", request.getSender());

        // --- HILO 1: Auditoría (Guardar en Disco) ---
        CompletableFuture.runAsync(() -> {
            String jsonRaw = gson.toJson(request);
            diskStorage.saveRawRequest(request.getSender(), jsonRaw);
        }).exceptionally(ex -> {
            logger.error("Error en backup de disco", ex);
            return null;
        });

        // --- HILO 2: Transformación y Kafka ---
        CompletableFuture.runAsync(() -> {
            // a) Transformar (paginar) - Simulación de proceso costoso
            List<String> pages = TextPaginator.paginate(request.getDocumento());
            ProcessedJob job = new ProcessedJob(request.getTitulo(), pages);

            // b) Serializar el trabajo procesado
            String jsonJob = gson.toJson(job);

            // c) Elegir Topic (B/N o Color)
            String topic = "print-bw";
            if ("Color".equalsIgnoreCase(request.getTipo())) {
                topic = "print-color";
            }

            // d) Enviar a Kafka
            ProducerRecord<String, String> record = new ProducerRecord<>(topic, request.getSender(), jsonJob);

            kafkaProducer.send(record, (metadata, exception) -> {
                if (exception == null) {
                    logger.info("ENVIADO A KAFKA [Topic: {}] [Id: {}]", metadata.topic(), job.getId());
                } else {
                    logger.error("FALLO envío Kafka", exception);
                }
            });
        }).exceptionally(ex -> {
            logger.error("Error en proceso Kafka", ex);
            return null;
        });
    }

    public void close() {
        if (kafkaProducer != null) {
            kafkaProducer.close();
            logger.info("Dispatcher cerrado.");
        }
    }
}
