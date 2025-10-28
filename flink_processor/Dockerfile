# 1. Usar la imagen base de Flink
FROM flink:1.18.1-scala_2.12-java11

# 2. Actualizar e instalar 'pip' y 'wget'
RUN apt-get update && apt-get install -y python3-pip wget

# 3. CREAR LA CARPETA
RUN mkdir -p /opt/flink/jars

# 4. Descargar el JAR "Todo en Uno" (¡ESTA ES LA CORRECCIÓN!)
RUN wget https://repo.maven.apache.org/maven2/org/apache/flink/flink-sql-connector-kafka/3.0.2-1.18/flink-sql-connector-kafka-3.0.2-1.18.jar -O /opt/flink/jars/flink-sql-connector-kafka.jar

# (Las líneas antiguas de wget para 'flink-connector-kafka.jar' y 'kafka-clients.jar' deben ser BORRADAS)

# 5. Instalar las dependencias de Python
COPY requirements.txt .
RUN pip3 install --no-cache-dir -r requirements.txt 

# 6. Copiar tu script de Flink
COPY flink_job.py /opt/flink/