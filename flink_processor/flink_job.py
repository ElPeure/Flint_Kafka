import os
import json
import logging
from pyflink.common import WatermarkStrategy, SimpleStringSchema, Types
from pyflink.datastream import StreamExecutionEnvironment, ProcessFunction, OutputTag
from pyflink.datastream.connectors.kafka import KafkaSource, KafkaSink, KafkaRecordSerializationSchema, KafkaOffsetsInitializer
from sentence_transformers import SentenceTransformer, util

# --- Tópicos de Kafka ---
TOPIC_RESPUESTAS = "topic_respuestas_llm_exitosas"
TOPIC_VALIDADOS = "topic_resultados_validados"
TOPIC_PREGUNTAS = "topic_preguntas_nuevas" # Para el feedback loop

# --- Parámetros ---
UMBRAL_SCORE = 0.4   # El estudiante define esto
MAX_INTENTOS = 3

# --- Cargar Modelo Globalmente ---
# Un estudiante haría esto en lugar de usar el método open()
# Funciona en modo local/simple, pero es malo para clusters grandes.
print("Cargando modelo SentenceTransformer... (puede tardar)")
try:
    model_global = SentenceTransformer("all-MiniLM-L6-v2")
    print("Modelo cargado exitosamente.")
except Exception as e:
    print(f"ERROR FATAL: No se pudo cargar el modelo de SBERT: {e}")
    exit(1)


# --- Clase de Scoring de Flink ---
class QualityScorer(ProcessFunction):
    
    def __init__(self):
        # Etiqueta para la "salida lateral" (low score)
        self.output_tag_low_score = OutputTag("low-score-output", Types.STRING())
        # No cargamos el modelo aquí

    # No hay método open(), usamos el modelo global

    def process_element(self, value, ctx):
        """
        Procesa cada mensaje que llega del stream.
        """
        global model_global # Usar el modelo global
        try:
            data = json.loads(value)
            
            # 1. Calcular Score
            emb1 = model_global.encode(data['respuesta_llm'], convert_to_tensor=True)
            emb2 = model_global.encode(data['respuesta_real'], convert_to_tensor=True)
            score = util.cos_sim(emb1, emb2).item()
            data['score'] = score
            
            intentos_actuales = data.get('intentos', 1)

            # 2. Decisión basada en Umbral
            if score >= UMBRAL_SCORE:
                # 2a. Score ALTO -> Tópico de validados
                print(f"Score ALTO ({score:.2f}). Enviando a DB.")
                yield json.dumps(data) 
            
            elif intentos_actuales < MAX_INTENTOS:
                # 2b. Score BAJO, reintentar -> Tópico de preguntas
                print(f"Score BAJO ({score:.2f}). Re-inyectando (Intento {intentos_actuales + 1}).")
                data['intentos'] = intentos_actuales + 1
                
                retry_data = {
                    "pregunta": data['pregunta'],
                    "respuesta_real": data['respuesta_real'],
                    "intentos": data['intentos']
                }
                ctx.output(self.output_tag_low_score, json.dumps(retry_data))
            
            else:
                # 2c. Score BAJO, max intentos -> Descartar
                print(f"Score BAJO ({score:.2f}). Máx intentos ({MAX_INTENTOS}). Descartando.")

        except Exception as e:
            print(f"ERROR al procesar scoring: {e}. Mensaje: {value}")

# --- Main Job de Flink ---
# --- Main Job de Flink ---
# --- Main Job de Flink ---
# --- Main Job de Flink ---
# --- Main Job de Flink ---
# --- Main Job de Flink ---
def run_flink_job():
    env = StreamExecutionEnvironment.get_execution_environment()
    kafka_host = os.getenv("KAFKA_HOST", "kafka:9092")

    # --- ¡ESTA ES LA CORRECCIÓN! ---
    # Añade solo el JAR "Todo en Uno"
    env.add_jars("file:///opt/flink/jars/flink-sql-connector-kafka.jar")
    # -------------------------------------
    
    print("Configurando Job de Flink...")
    
    # 1. Fuente (Source): Kafka 'topic_respuestas_llm_exitosas'
    kafka_source = KafkaSource.builder() \
        .set_bootstrap_servers(kafka_host) \
        .set_topics(TOPIC_RESPUESTAS) \
        .set_group_id("flink-scorers-group") \
        .set_starting_offsets(KafkaOffsetsInitializer.earliest()) \
        .set_value_only_deserializer(SimpleStringSchema()) \
        .build()

    stream = env.from_source(kafka_source, WatermarkStrategy.no_watermarks(), "Kafka Source (Respuestas LLM)")

    # 2. Transformación (Process): Aplicar scoring y dividir el flujo
    scorer_process = QualityScorer()
    main_stream = stream.process(scorer_process, output_type=Types.STRING())
    low_score_stream = main_stream.get_side_output(scorer_process.output_tag_low_score)

    # 3. Salida (Sink) 1: Resultados Válidos -> 'topic_resultados_validados'
    kafka_sink_validos = KafkaSink.builder() \
        .set_bootstrap_servers(kafka_host) \
        .set_record_serializer(KafkaRecordSerializationSchema.builder()
            .set_topic(TOPIC_VALIDADOS)
            .set_value_serialization_schema(SimpleStringSchema()) \
            .build()
        ) \
        .build()
    
    main_stream.sink_to(kafka_sink_validos).name("Kafka Sink (Válidos -> DB)")

    # 4. Salida (Sink) 2: Reintentos -> 'topic_preguntas_nuevas' (Feedback Loop)
    kafka_sink_reintentos = KafkaSink.builder() \
        .set_bootstrap_servers(kafka_host) \
        .set_record_serializer(KafkaRecordSerializationSchema.builder()
            .set_topic(TOPIC_PREGUNTAS) # Re-inyecta al tópico inicial
            .set_value_serialization_schema(SimpleStringSchema()) \
            .build()
        ) \
        .build()

    low_score_stream.sink_to(kafka_sink_reintentos).name("Kafka Sink (Reintentos -> Preguntas)")

    # Ejecutar el Job
    print("Iniciando Job de Flink...")
    env.execute("Pipeline_Scoring_LLM_Calidad")

if __name__ == "__main__":
    run_flink_job()