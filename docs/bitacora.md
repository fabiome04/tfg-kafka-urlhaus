¿Por qué es imprescindible para este proyecto? Apache Kafka ejecuta la JVM (Java Virtual Machine) con un consumo de memoria elevado. Si durante una simulación masiva de eventos la RAM física (8 GB) se llena por completo, el sistema operativo activaría el proceso OOM Killer (Out Of Memory) y colapsaría los contenedores de Docker. La Swap actúa como una válvula de escape temporal que evita que el sistema se caiga. 

por qué Docker Engine y no Docker Desktop (sin capa de virtualización adicional, despliegue reproducible por fichero, menor consumo) y por qué virtio-net frente a e1000 (mejor rendimiento y estabilidad en transferencias sostenidas, evitando resets que contaminarían las mediciones de latencia). Ese tipo de detalle es lo que distingue una memoria descriptiva de una memoria argumentada. 

Tres decisiones que conviene que entiendas, porque van a la memoria:

El doble listener. EXTERNAL (9092) es por donde entran tus scripts de Python desde dentro de la VM; INTERNAL (19092) es por donde kafka-ui habla con el broker a través de la red interna de Docker. Kafka anuncia a cada cliente la dirección por la que debe volver a conectarse, y si solo defines un listener, o falla la UI o fallan los scripts. Es el error de configuración más frecuente con Kafka en Docker.

Los bindings distintos. Kafka escucha solo en 127.0.0.1, así que el broker no queda expuesto ni siquiera dentro de la red NAT: solo procesos de la propia VM pueden hablarle. kafka-ui sí escucha en 0.0.0.0 porque necesitas verlo desde el navegador de Windows a través del reenvío de puertos. En un TFG de ciberseguridad, aplicar principio de mínima exposición y explicarlo suma.

AUTO_CREATE_TOPICS_ENABLE: 'false'. Un error tipográfico en un nombre de topic no crea silenciosamente un topic fantasma con configuración por defecto: falla y te enteras. Con un topic compactado en juego, esto importa.

Agregación por host, no por URL. Un mismo host aloja decenas de URLs maliciosas. Como la clave del topic es el host, se publica un indicador por host que resume todas sus URLs. Sin esto, los mensajes se pisarían entre sí y perderías información en la compactación.

Deduplicación por huella SHA-256. Solo se republica lo que ha cambiado. Con un ciclo de 15 minutos, republicar miles de indicadores idénticos saturaría el topic y falsearía las métricas.

Estado local frente a rehidratación desde el topic. El ingestor guarda su estado de deduplicación en data/estado_ingestor.json. El motor de enriquecimiento, en cambio, reconstruirá el suyo leyendo el topic compactado desde el offset 0 — ahí es donde se demuestra el argumento de que el topic es la base de datos.