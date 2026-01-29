package org.cuatrovientos.psp.eliam.kafka.util;

import java.io.File;
import java.io.FileWriter;
import java.io.IOException;

public class DiskStorageService {
    private static final String BASE_DIR = "sistema_ficheros/buzon_entrada";

    /**
     * Guarda el contenido JSON original en un archivo dentro de la carpeta del
     * sender.
     * Estructura: sistema_ficheros/buzon_entrada/{sender}/{timestamp}.json
     */
    public void saveRawRequest(String sender, String jsonContent) {
        try {
            // 1. Normalizar el nombre del sender (quitar espacios, etc para evitar
            // problemas de rutas)
            String safeSender = sender.replaceAll("[^a-zA-Z0-9]", "_");

            // 2. Crear directorio si no existe
            File senderDir = new File(BASE_DIR, safeSender);
            if (!senderDir.exists()) {
                senderDir.mkdirs();
            }

            // 3. Crear archivo con timestamp para que sea único
            String fileName = System.currentTimeMillis() + ".json";
            File file = new File(senderDir, fileName);

            // 4. Escribir contenido
            try (FileWriter writer = new FileWriter(file)) {
                writer.write(jsonContent);
            }

            System.out.println("[DiskStorage] Backup guardado para " + sender + ": " + file.getPath());

        } catch (IOException e) {
            System.err.println("[DiskStorage] Error guardando archivo: " + e.getMessage());
            e.printStackTrace();
        }
    }
}
