package org.cuatrovientos.psp.eliam.kafka.model;

import java.util.List;
import java.util.UUID;

/**
 * Representa el trabajo de impresión listo para ser consumido por las
 * impresoras.
 * Este objeto es el resultado de procesar un PrintRequest original.
 */
public class ProcessedJob {
    private String id; // Identificador único del trabajo
    private String titulo;
    private List<String> paginas; // El texto dividido en páginas de 400 chars
    private int totalPaginas;

    public ProcessedJob() {
    }

    public ProcessedJob(String titulo, List<String> paginas) {
        this.id = UUID.randomUUID().toString();
        this.titulo = titulo;
        this.paginas = paginas;
        this.totalPaginas = paginas.size();
    }

    public String getId() {
        return id;
    }

    public String getTitulo() {
        return titulo;
    }

    public List<String> getPaginas() {
        return paginas;
    }

    public int getTotalPaginas() {
        return totalPaginas;
    }

    public void setTitulo(String titulo) {
        this.titulo = titulo;
    }

    public void setPaginas(List<String> paginas) {
        this.paginas = paginas;
        this.totalPaginas = paginas != null ? paginas.size() : 0;
    }

    @Override
    public String toString() {
        return "ProcessedJob{id='" + id + "', titulo='" + titulo + "', paginas=" + totalPaginas + "}";
    }
}
