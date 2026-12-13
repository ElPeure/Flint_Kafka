# Pipeline de preguntas a un LLM con Kafka y Apache Flink (PyFlink)

Versión de la tarea 2 de Sistemas Distribuidos (UDP) en la que la validación de respuestas corre como un job de **Apache Flink** con PyFlink, en vez de un consumidor de Kafka normal.

## Flujo

1. `app` lee preguntas del dataset de Yahoo! Answers y las publica en `topic_preguntas_nuevas`.
2. `llm_worker` las consume y le pide la respuesta a `phi3` en Ollama.
3. El job de Flink (`flink_job.py`) lee desde `topic_respuestas_llm_exitosas` y calcula la similitud coseno entre la respuesta del LLM y la del dataset (`all-MiniLM-L6-v2`).
   - Si el score es mayor o igual a 0.4, manda el resultado a `topic_resultados_validados`.
   - Si es menor, la pregunta vuelve a `topic_preguntas_nuevas`, lo que arma un ciclo de reintento.
4. `db_worker` consume los resultados validados y los guarda en MySQL.

## Tecnologías

Python, Apache Flink 1.18 (PyFlink, KafkaSource/KafkaSink), Apache Kafka + Zookeeper, Docker Compose, Ollama (phi3), MySQL 8, sentence-transformers.

## Cómo correrlo

```bash
docker compose up -d
```

La primera vez hay que descargar el modelo en el contenedor de Ollama:

```bash
docker exec -it ollama bash
ollama pull phi3
```

El archivo `Planificacion.txt` tiene las notas que usé para diseñar el sistema.

Hay otra versión hecha con microservicios en Flask: [pipeline-llm-kafka-microservicios](https://github.com/ElPeure/pipeline-llm-kafka-microservicios).
