package org.cuatrovientos.psp.eliam.kafka.consumer;

public class ColorPrinter extends PrinterConsumer {
    public ColorPrinter(String printerId) {
        // ID: printerId
        // Group: printers-color-group
        // Topic: print-color
        // OutputFolder: color
        super(printerId, "printers-color-group", "print-color", "color");
    }
}
