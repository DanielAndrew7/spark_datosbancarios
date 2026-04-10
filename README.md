1. generador.py (Producer)
Este script actúa como el Productor dentro de la arquitectura de Kafka. Su objetivo es simular una fuente de datos continua que emite eventos de transacciones financieras en tiempo real.

Tecnología: Python con la librería kafka-python.

Funcionalidades Clave:

Simulación de Eventos: Genera registros aleatorios (JSON) que contienen ID de transacción, monto y ubicación geográfica.

Serialización de Datos: Transforma los diccionarios de Python a formato binario JSON UTF-8 para su correcta transmisión por la red.

Conectividad: Se comunica de forma asíncrona con el Broker de Kafka a través del puerto 9092, enviando mensajes al topic definido como transacciones-vivo.

Uso: Sirve para emular el comportamiento de una pasarela de pagos o un sensor IoT que envía datos constantemente.

2. streaming.py (Consumer & Processor)
Es el motor de procesamiento del sistema, desarrollado con PySpark (Spark Structured Streaming). Se encarga de consumir, transformar y analizar los datos que llegan desde Kafka.

Tecnología: PySpark con el conector spark-sql-kafka.

Funcionalidades Clave:

Gestión de Esquemas (Schema Enforcement): Define una estructura estricta (StructType) para los datos entrantes, asegurando que cada campo (monto, ID, ciudad) sea del tipo correcto (Double, String, etc.).

Ingesta desde Kafka: Utiliza el método readStream para suscribirse al topic y procesar los datos con una latencia de milisegundos.

Procesamiento Analítico: Implementa agregaciones en tiempo real (como groupBy y count) para monitorear el volumen de transacciones por ciudad mientras los datos fluyen.

Modo de Salida (Output Mode): Utiliza el modo complete para actualizar continuamente una tabla de resultados en la consola, permitiendo la visualización inmediata del comportamiento del sistema.

Importancia: Este script demuestra cómo manejar el procesamiento de estados y la escalabilidad horizontal en entornos de Big Data.
