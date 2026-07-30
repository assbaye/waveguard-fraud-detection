# waveguard_detector.py — Moteur de détection de fraude WaveGuard
# Spark Structured Streaming : Règle 1 (vélocité) + Règle 2 (volume)
# Sinks : Parquet (Data Lake) + Console (debug)

from pyspark.sql import SparkSession
from pyspark.sql.functions import (
    from_json, col, window, count, sum as spark_sum,
    current_timestamp, lit
)
from pyspark.sql.types import (
    StructType, StructField, StringType, DoubleType,
    TimestampType, BooleanType
)

#  Configuration Spark 
spark = SparkSession.builder \
    .appName('WaveGuard_FraudDetector') \
    .config(
        'spark.jars.packages',
        'org.apache.spark:spark-sql-kafka-0-10_2.12:3.5.0'
    ) \
    .config(
        'spark.sql.streaming.checkpointLocation',
        '/tmp/waveguard_checkpoint'
    ) \
    .getOrCreate()

spark.sparkContext.setLogLevel('WARN')

print('=' * 55)
print('   WaveGuard Detector démarré')
print('=' * 55)

# Schéma JSON des transactions
schema = StructType([
    StructField('transaction_id',   StringType(),    True),
    StructField('timestamp',        TimestampType(), True),
    StructField('sender_id',        StringType(),    True),
    StructField('receiver_id',      StringType(),    True),
    StructField('amount_fcfa',      DoubleType(),    True),
    StructField('transaction_type', StringType(),    True),
    StructField('location',         StringType(),    True),
    StructField('is_flagged',       BooleanType(),   True),
])

# Lecture du flux Kafka 
raw_stream = spark.readStream \
    .format('kafka') \
    .option('kafka.bootstrap.servers', 'kafka:29092') \
    .option('subscribe', 'transactions') \
    .option('startingOffsets', 'latest') \
    .load()

#  Parsing JSON 
parsed_df = raw_stream \
    .selectExpr('CAST(value AS STRING) as json_str', 'timestamp as kafka_ts') \
    .select(from_json(col('json_str'), schema).alias('data'), col('kafka_ts')) \
    .select('data.*', 'kafka_ts')

#  Watermark 
df_with_watermark = parsed_df.withWatermark('timestamp', '2 minutes')


# ════════════════════════════════════════════════════════════════
# RÈGLE 1 — Fraude par vélocité
# > 5 transactions depuis un même compte en 5 minutes
# Fenêtre glissante : durée 5 min, slide 1 min
# ════════════════════════════════════════════════════════════════
velocity_fraud = df_with_watermark \
    .groupBy(
        window(col('timestamp'), '5 minutes', '1 minute'),
        col('sender_id')
    ) \
    .agg(count('*').alias('tx_count')) \
    .filter(col('tx_count') > 5) \
    .select(
        col('sender_id'),
        col('window.start').alias('window_start'),
        col('window.end').alias('window_end'),
        col('tx_count'),
        lit('VELOCITY_FRAUD').alias('fraud_type'),
        current_timestamp().alias('detected_at')
    )


# ════════════════════════════════════════════════════════════════
# RÈGLE 2 — Fraude par volume
# Montant total > 500 000 FCFA depuis un même compte sur 10 minutes
# Fenêtre glissante : durée 10 min, slide 2 min
# ════════════════════════════════════════════════════════════════
volume_fraud = df_with_watermark \
    .groupBy(
        window(col('timestamp'), '10 minutes', '2 minutes'),
        col('sender_id')
    ) \
    .agg(spark_sum('amount_fcfa').alias('total_amount')) \
    .filter(col('total_amount') > 500_000) \
    .select(
        col('sender_id'),
        col('window.start').alias('window_start'),
        col('window.end').alias('window_end'),
        col('total_amount'),
        lit('VOLUME_FRAUD').alias('fraud_type'),
        current_timestamp().alias('detected_at')
    )


# ════════════════════════════════════════════════════════════════
# SINKS
# ════════════════════════════════════════════════════════════════

def write_to_datalake(df, fraud_type_label):
    """
    Sink Parquet : sauvegarde les alertes dans le Data Lake local.
    outputMode='append' — format Parquet immuable, ajout uniquement.
    Trigger toutes les 30 secondes pour limiter les petits fichiers.
    """
    return df \
        .writeStream \
        .format('parquet') \
        .option('path', f'/tmp/waveguard_lake/{fraud_type_label}') \
        .option('checkpointLocation', f'/tmp/checkpoint_lake_{fraud_type_label}') \
        .outputMode('append') \
        .trigger(processingTime='30 seconds') \
        .start()


def write_to_console(df, fraud_type_label):
    """
    Sink console : affiche les alertes en temps réel (debug).
    outputMode='update' — affiche uniquement les lignes modifiées.
    """
    return df \
        .writeStream \
        .format('console') \
        .option('truncate', False) \
        .outputMode('update') \
        .trigger(processingTime='30 seconds') \
        .start()


# Lancement des queries 
print('[INFO] Démarrage des queries de détection...')

# Règle 1 — Vélocité
q1_lake    = write_to_datalake(velocity_fraud, 'velocity')
q1_console = write_to_console(velocity_fraud, 'velocity_console')

# Règle 2 — Volume
q2_lake    = write_to_datalake(volume_fraud, 'volume')
q2_console = write_to_console(volume_fraud, 'volume_console')

print('[INFO] Toutes les queries sont actives. En attente de transactions...')
print('[INFO] Ctrl+C pour arrêter.')

spark.streams.awaitAnyTermination()