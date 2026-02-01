# Sistema de Cola de Impresión con Kafka

Este proyecto implementa un sistema de gestión de colas de impresión distribuido utilizando **Apache Kafka** y **Java**.
Simula un entorno empresarial donde múltiples empleados envían documentos que son procesados, transformados y enrutados a impresoras específicas (B/N o Color) de forma paralela y eficiente.

---

## 🚀 Arquitectura del Sistema

El sistema cumple estrictamente con el patrón **Productor-Consumidor** y utiliza procesamiento asíncrono para maximizar el rendimiento.

### 1. Productor (Empleados & Dispatcher)
*   **Simulación de Empleados**: Generan peticiones de impresión con documentos reales (archivos `.txt` de ejemplo).
*   **Dispatcher Service**: Actúa como intermediario inteligente. Al recibir una petición, lanza **dos hilos en paralelo** (`CompletableFuture`):
    *   **Hilo A (Auditoría)**: Guarda el JSON original sin procesar en `sistema_ficheros/buzon_entrada/{sender}/`.
    *   **Hilo B (Procesamiento)**: 
        1. Divide el texto en páginas de 400 caracteres.
        2. Serializa el trabajo a un nuevo JSON (`ProcessedJob`).
        3. Envía el mensaje al **Topic** correspondiente de Kafka (`print-bw` o `print-color`).

### 2. Broker (Apache Kafka)
*   **Topic `print-bw`**: Cola para documentos en Blanco y Negro.
*   **Topic `print-color`**: Cola para documentos a Color.
*   **Particionado**: Se utiliza la clave del mensaje (nombre del empleado) para garantizar orden en el envío si fuera necesario.

### 3. Consumidores (Impresoras)
*   **Grupo `printers-bw-group`**: 3 hilos consumidores ("Impresoras") compitiendo por los mensajes del topic `print-bw`.
*   **Grupo `printers-color-group`**: 2 hilos consumidores compitiendo por los mensajes del topic `print-color`.
*   **Simulación de Impresión**: Cada impresora guarda el resultado final paginado en `sistema_ficheros/impresoras/{tipo}/{id_impresora}/`.

---

## 🛠️ Requisitos Previos

*   **Java JDK 17 o superior** (Probado con JDK 25).
*   **Apache Kafka** (Probado con versión 3.7+ / 4.x).
*   **Maven** para la gestión de dependencias.

---

## ⚙️ Puesta en Marcha (Entorno Local Windows)

Esta guía asume que tienes Kafka descargado en tu disco (ej. `C:\kafka_2.13-4.1.1`).

### 1. Configurar e Iniciar Kafka (Modo KRaft)
Kafka requiere Java. En PowerShell, asegúrate de apuntar al JDK correcto antes de iniciar:

```powershell
# 1. Configurar JAVA_HOME (Ajusta la ruta a tu instalación real de Java)
$env:JAVA_HOME = "C:\Program Files\Java\jdk-25"

# 2. Ir al directorio de Kafka
cd C:\kafka_2.13-4.1.1

# 3. Iniciar el servidor Kafka
.\bin\windows\kafka-server-start.bat .\config\server.properties
```

> **Nota**: Espera unos segundos hasta que veas logs indicando que el broker está "RUNNING". No cierres esta ventana.

### 2. Ejecutar la Simulación
Abre el proyecto en tu IDE (IntelliJ / VS Code) o usa Maven desde la terminal en la raíz del proyecto:

```powershell
# Compilar y ejecutar
mvn clean compile exec:java -Dexec.mainClass="org.cuatrovientos.psp.eliam.kafka.Main"
```

El programa principal (`Main.java`):
1.  Arrancará 5 hilos de impresión (3 B/N, 2 Color).
2.  Leerá los archivos `.txt` de la carpeta `documentos_ejemplo`.
3.  Simulará el envío de trabajos por parte de varios empleados.
4.  Verás en consola el proceso de envío y recepción en tiempo real.
5.  Al finalizar, se cerrará automáticamente.

---

## 📂 Estructura de Salida

Tras la ejecución, verifica la carpeta `sistema_ficheros` en la raíz del proyecto para ver los resultados:

```text
sistema_ficheros/
├── buzon_entrada/              # Auditoría (JSONs originales)
│   ├── Carlos_Andrés/
│   │   └── 170001234.json
│   └── ...
└── impresoras/                 # Salida final (Archivos paginados)
    ├── blancoynegro/
    │   ├── BN-01/
    │   └── BN-02/
    └── color/
        ├── COLOR-01/
        └── COLOR-02/
```

---

## 🧹 Limpieza y Reinicio

Para reiniciar el sistema completamente y borrar datos antiguos de Kafka (útil si hay errores de offsets):

1.  Detén el servidor Kafka (`Ctrl + C`).
2.  Borra la carpeta de logs de Kafka (normalmente en `C:\tmp\kafka-logs` o configurado en `server.properties`).
3.  Borra la carpeta `sistema_ficheros` del proyecto para limpiar las pruebas anteriores.

---
**Autor**: Miguel Goyena (Simulado por Asistente AI)
**Asignatura**: PSP - Procesos y Servicios
