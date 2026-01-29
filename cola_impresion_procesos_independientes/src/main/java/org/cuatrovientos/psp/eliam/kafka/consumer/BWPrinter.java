package org.cuatrovientos.psp.eliam.kafka.consumer;

public class BWPrinter extends PrinterConsumer {
    public BWPrinter(String printerId) {
        // ID: printerId
        // Group: printers-bw-group
        // Topic: print-bw
        // OutputFolder: blancoynegro
        super(printerId, "printers-bw-group", "print-bw", "blancoynegro");
    }
}
