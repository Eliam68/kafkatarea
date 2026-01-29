package org.cuatrovientos.psp.eliam.kafka.model;

/**
 * Solicitud de impresión original enviada por un empleado.
 * Estructura JSON: { "titulo":, "documento":, "tipo":,"sender": }
 */
public class PrintRequest {
    private String titulo;
    private String documento;
    private String tipo; // "B/N" o "Color"
    private String sender;

    public PrintRequest() {
    }

    public PrintRequest(String titulo, String documento, String tipo, String sender) {
        this.titulo = titulo;
        this.documento = documento;
        this.tipo = tipo;
        this.sender = sender;
    }

    // Getters
    public String getTitulo() {
        return titulo;
    }

    public String getDocumento() {
        return documento;
    }

    public String getTipo() {
        return tipo;
    }

    public String getSender() {
        return sender;
    }

    // Setters
    public void setTitulo(String titulo) {
        this.titulo = titulo;
    }

    public void setDocumento(String documento) {
        this.documento = documento;
    }

    public void setTipo(String tipo) {
        this.tipo = tipo;
    }

    public void setSender(String sender) {
        this.sender = sender;
    }

    @Override
    public String toString() {
        return "PrintRequest{titulo='" + titulo + "', sender='" + sender + "', tipo='" + tipo + "'}";
    }
}
