package org.cuatrovientos.psp.eliam.kafka.util;

import java.util.List;
import java.util.ArrayList;

public class TextPaginator {
    /**
     * Divide un texto en una lista de páginas con un tamaño máximo.
     * 
     * @param text Texto completo a dividir.
     * @return Lista de Strings, cada uno representando una página.
     */
    public static List<String> paginate(String text) {
        if (text == null || text.isEmpty()) {
            return List.of();
        }

        List<String> pages = new ArrayList<>();
        int length = text.length();
        int outputLength = 400; // Máximo 400 caracteres por página

        for (int i = 0; i < length; i += outputLength) {
            // Calcular el índice final sin desbordar el tamaño del texto
            int end = Math.min(length, i + outputLength);
            pages.add(text.substring(i, end));
        }

        return pages;
    }
}
