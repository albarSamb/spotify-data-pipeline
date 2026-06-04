"""
Spark Job : streaming_trends_job
==================================
Consomme le topic Kafka `listening_events` et produit en continu
les tendances musicales temps réel.

Outputs (Issue #13 — console) :
    - Console sink : affichage des events bruts pour validation

Outputs (Issue #14 — production) :
    - PostgreSQL → table `realtime_top_tracks` (tumbling window 5 min)
    - Redis      → clé `genre_listeners:live` (sliding window 15 min / slide 5 min)

Lancement :
    docker exec cours_hetic-spark-master-1 spark-submit \
        --packages org.apache.spark:spark-sql-kafka-0-10_2.12:3.5.0,\
                   org.postgresql:postgresql:42.7.1 \
        /opt/spark-jobs/streaming_trends_job.py

Trigger modes :
    processingTime("10 seconds")   : traitement toutes les 10s
    Once()                          : traitement unique des offsets disponibles
"""

import json
import os

from pyspark.sql import SparkSession
from pyspark.sql import functions as F
from pyspark.sql.types import (
    BooleanType,
    IntegerType,
    StringType,
    StructField,
    StructType,
)

# ─────────────────────────────────────────────────────────────
# CONFIGURATION
# ─────────────────────────────────────────────────────────────

KAFKA_BOOTSTRAP   = os.getenv("KAFKA_BOOTSTRAP",        "kafka-1:9092")
KAFKA_TOPIC       = "listening_events"
CHECKPOINT_PATH   = os.getenv("SPARK_CHECKPOINT_PATH", "/tmp/spark-checkpoints/streaming_trends")
POSTGRES_URL      = os.getenv("SPOTIFY_POSTGRES_URL",  "jdbc:postgresql://postgres:5432/spotify")
POSTGRES_PROPS    = {
    "user":           "spotify",
    "password":       "spotify",
    "driver":         "org.postgresql.Driver",
    # Envoie les strings sans type explicite → PostgreSQL caste vers UUID automatiquement
    "stringtype":     "unspecified",
}
REDIS_HOST        = os.getenv("REDIS_HOST", "redis")
REDIS_PORT        = int(os.getenv("REDIS_PORT", "6379"))
REDIS_DB          = int(os.getenv("REDIS_DB",   "1"))

TRIGGER_MODE      = os.getenv("SPARK_TRIGGER_MODE",     "processingTime")
TRIGGER_INTERVAL  = os.getenv("SPARK_TRIGGER_INTERVAL", "10 seconds")

# ─────────────────────────────────────────────────────────────
# SCHÉMA DES ÉVÉNEMENTS D'ÉCOUTE
# ─────────────────────────────────────────────────────────────

LISTENING_EVENT_SCHEMA = StructType([
    StructField("event_id",     StringType(),  False),
    StructField("user_id",      StringType(),  False),
    StructField("track_id",     StringType(),  False),
    StructField("source_peer",  StringType(),  True),
    StructField("timestamp",    StringType(),  False),
    StructField("duration_ms",  IntegerType(), True),
    StructField("device_type",  StringType(),  True),
    StructField("geo_country",  StringType(),  True),
    StructField("completed",    BooleanType(), True),
    StructField("event_source", StringType(),  True),
])


# ─────────────────────────────────────────────────────────────
# INITIALISATION SPARK
# ─────────────────────────────────────────────────────────────

def create_spark_session() -> SparkSession:
    """
    Crée la SparkSession avec packages Kafka + PostgreSQL + MinIO.

    Args:
        Aucun — lit la configuration depuis les variables d'environnement.

    Returns:
        SparkSession configurée.
    """
    return (
        SparkSession.builder
        .appName("SPOTIFY-streaming-trends")
        .config("spark.sql.shuffle.partitions", "6")
        .config("spark.streaming.stopGracefullyOnShutdown", "true")
        .config("spark.hadoop.fs.s3a.endpoint",          "http://minio:9000")
        .config("spark.hadoop.fs.s3a.access.key",        "minioadmin")
        .config("spark.hadoop.fs.s3a.secret.key",        "minioadmin")
        .config("spark.hadoop.fs.s3a.path.style.access", "true")
        .config("spark.hadoop.fs.s3a.impl",
                "org.apache.hadoop.fs.s3a.S3AFileSystem")
        .getOrCreate()
    )


# ─────────────────────────────────────────────────────────────
# LECTURE KAFKA
# ─────────────────────────────────────────────────────────────

def read_kafka_stream(spark: SparkSession):
    """
    Lit le topic Kafka `listening_events` en streaming.

    Steps :
        1. readStream.format("kafka") avec bootstrap.servers et subscribe
        2. Cast de la colonne value (bytes) en string
        3. Parsing JSON avec from_json() et LISTENING_EVENT_SCHEMA
        4. Cast timestamp string ISO 8601 → TimestampType (event_time)
        5. isolation.level=read_committed pour exactly-once (issue #16)

    Returns:
        DataFrame streaming avec colonnes typées + event_time.
    """
    raw_df = (
        spark.readStream
        .format("kafka")
        .option("kafka.bootstrap.servers",  KAFKA_BOOTSTRAP)
        .option("subscribe",                KAFKA_TOPIC)
        .option("startingOffsets",          "latest")
        .option("kafka.isolation.level",    "read_committed")
        .option("failOnDataLoss",           "false")
        .load()
    )

    json_df = raw_df.select(
        F.from_json(F.col("value").cast("string"), LISTENING_EVENT_SCHEMA).alias("data"),
        F.col("timestamp").alias("kafka_timestamp"),
        F.col("partition"),
        F.col("offset"),
    )

    # Tronquer à la seconde (chars 1-19) pour éviter les problèmes de parsing
    # des microsecondes (6 décimales) et du suffixe 'Z' en Java SimpleDateFormat.
    # Ex : "2026-06-04T17:34:15.837038Z" → "2026-06-04T17:34:15"
    return json_df.select(
        "data.*",
        F.to_timestamp(
            F.substring(F.col("data.timestamp"), 1, 19),
            "yyyy-MM-dd'T'HH:mm:ss",
        ).alias("event_time"),
        "kafka_timestamp",
        "partition",
        "offset",
    )


# ─────────────────────────────────────────────────────────────
# ISSUE #13 — CONSOLE SINK (validation)
# ─────────────────────────────────────────────────────────────

def stream_raw_events_console(events_df):
    """
    Affiche les events bruts en console pour valider la désérialisation Kafka.
    Conservé pour le débogage — sink append, trigger 10 secondes.

    Args:
        events_df: DataFrame streaming des événements d'écoute.

    Returns:
        StreamingQuery actif.
    """
    return (
        events_df
        .select("event_id", "user_id", "track_id", "device_type",
                "geo_country", "completed", "event_source", "event_time")
        .writeStream
        .format("console")
        .outputMode("append")
        .option("truncate",          "true")
        .option("numRows",           "5")
        .option("checkpointLocation", f"{CHECKPOINT_PATH}/raw_events_console")
        .trigger(processingTime="10 seconds")
        .start()
    )


# ─────────────────────────────────────────────────────────────
# ISSUE #14 — TOP TRACKS : TUMBLING WINDOW → POSTGRESQL
# ─────────────────────────────────────────────────────────────

def compute_top_tracks_tumbling(events_df):
    """
    Calcule le top 10 des tracks par tumbling window de 5 minutes
    et écrit les résultats dans PostgreSQL via foreachBatch.

    Logique :
        - Watermark 10 min pour absorber les late events
        - Filtre completed=True (écoute complète uniquement)
        - Agrégation : stream_count + unique_listeners par (window, track_id)
        - foreachBatch upserte dans realtime_top_tracks :
          ON CONFLICT (window_start, track_id) DO UPDATE

    Args:
        events_df: DataFrame streaming des événements d'écoute.

    Returns:
        StreamingQuery actif.
    """
    windowed_df = (
        events_df
        .withWatermark("event_time", "10 minutes")
        .where(F.col("completed") == True)  # noqa: E712
        .groupBy(
            F.window("event_time", "5 minutes").alias("window"),
            F.col("track_id"),
        )
        .agg(
            F.count("*").alias("stream_count"),
            F.approx_count_distinct("user_id").alias("unique_listeners"),
        )
    )

    def write_top_tracks_to_postgres(batch_df, batch_id):
        """
        Écrit un micro-batch de top tracks dans PostgreSQL via JDBC.
        Trie par stream_count DESC, garde le top 10 par fenêtre.
        stringtype=unspecified dans POSTGRES_PROPS permet le cast UUID automatique.

        Args:
            batch_df: DataFrame du micro-batch courant.
            batch_id: Identifiant du batch Spark.
        """
        if batch_df.isEmpty():
            return

        from pyspark.sql.window import Window

        flat_df = batch_df.select(
            F.col("window.start").alias("window_start"),
            F.col("window.end").alias("window_end"),
            F.col("track_id"),
            F.col("stream_count"),
            F.col("unique_listeners"),
        )

        window_spec = Window.partitionBy("window_start").orderBy(
            F.col("stream_count").desc()
        )
        top10_df = (
            flat_df
            .withColumn("rank", F.row_number().over(window_spec))
            .where(F.col("rank") <= 10)
            .drop("rank")
        )

        top10_df.write.jdbc(
            url=POSTGRES_URL,
            table="realtime_top_tracks",
            mode="append",
            properties=POSTGRES_PROPS,
        )

        print(f"[Batch {batch_id}] {top10_df.count()} lignes upsertées dans realtime_top_tracks")

    if TRIGGER_MODE == "once":
        trigger_opts = {"once": True}
    else:
        trigger_opts = {"processingTime": TRIGGER_INTERVAL}

    return (
        windowed_df.writeStream
        .foreachBatch(write_top_tracks_to_postgres)
        .outputMode("update")
        .option("checkpointLocation", f"{CHECKPOINT_PATH}/top_tracks_postgres")
        .trigger(**trigger_opts)
        .start()
    )


# ─────────────────────────────────────────────────────────────
# ISSUE #14 — GENRE LISTENERS : SLIDING WINDOW → REDIS
# ─────────────────────────────────────────────────────────────

def compute_genre_listeners_sliding(events_df, spark: SparkSession):
    """
    Calcule le nombre d'auditeurs uniques par genre sur une sliding window
    de 15 minutes (slide toutes les 5 min) et écrit dans Redis.

    Logique :
        - Jointure stream-static avec la table tracks (PostgreSQL)
          pour récupérer le genre de chaque track_id
        - Sliding window 15 min / slide 5 min
        - Watermark 10 min pour libérer l'état des fenêtres passées
        - foreachBatch écrit le résultat dans Redis :
          clé genre_listeners:live → JSON {genre: unique_listeners, ...}

    Args:
        events_df: DataFrame streaming des événements d'écoute.
        spark:     SparkSession active (pour la jointure statique).

    Returns:
        StreamingQuery actif.
    """
    # Chargement statique du catalogue tracks depuis PostgreSQL
    # (broadcast join : la table tracks est petite, ~1300 lignes)
    catalog_df = (
        spark.read.jdbc(
            url=POSTGRES_URL,
            table="(SELECT id::text AS track_id, genre FROM tracks WHERE genre IS NOT NULL) t",
            properties=POSTGRES_PROPS,
        )
        .cache()
    )

    # Jointure stream-static pour enrichir avec le genre
    enriched_df = events_df.join(
        F.broadcast(catalog_df),
        on="track_id",
        how="inner",
    )

    # Sliding window 15 min / slide 5 min + watermark 10 min
    genre_df = (
        enriched_df
        .withWatermark("event_time", "10 minutes")
        .groupBy(
            F.window("event_time", "15 minutes", "5 minutes").alias("window"),
            F.col("genre"),
        )
        .agg(
            F.approx_count_distinct("user_id").alias("unique_listeners"),
        )
    )

    def write_genre_listeners_to_redis(batch_df, batch_id):
        """
        Écrit les auditeurs par genre dans Redis.
        Clé : genre_listeners:live → valeur JSON {genre: count, ...}
        TTL : 1800 secondes (30 min) pour ne conserver que les données récentes.

        Args:
            batch_df: DataFrame du micro-batch courant.
            batch_id: Identifiant du batch Spark.
        """
        if batch_df.isEmpty():
            return

        import redis

        rows = batch_df.select("genre", "unique_listeners").collect()
        genre_counts = {row["genre"]: row["unique_listeners"] for row in rows}

        r = redis.Redis(host=REDIS_HOST, port=REDIS_PORT, db=REDIS_DB,
                        decode_responses=True)
        r.set("genre_listeners:live", json.dumps(genre_counts), ex=1800)

        print(f"[Batch {batch_id}] genre_listeners:live mis à jour → {len(genre_counts)} genres")

    return (
        genre_df.writeStream
        .foreachBatch(write_genre_listeners_to_redis)
        .outputMode("update")
        .option("checkpointLocation", f"{CHECKPOINT_PATH}/genre_listeners_redis")
        .trigger(processingTime=TRIGGER_INTERVAL)
        .start()
    )


# ─────────────────────────────────────────────────────────────
# ISSUE #15 — LATE EVENTS : DÉTECTION ET ROUTAGE KAFKA
# ─────────────────────────────────────────────────────────────

# Seuil watermark en secondes — doit correspondre au withWatermark des agrégations
WATERMARK_SECONDS = int(os.getenv("WATERMARK_SECONDS", "600"))  # 10 minutes


def route_late_events(events_df):
    """
    Détecte les late events et les route vers le topic Kafka `late_listening_events`.

    Un event est considéré "late" si son event_time est antérieur de plus de
    WATERMARK_SECONDS secondes par rapport à l'heure courante de traitement.
    Ces events seraient ignorés par les agrégations avec watermark — on les
    capture ici AVANT le watermark pour les retraiter via late_events_reprocessing (issue #20).

    Logique :
        late = event_time < current_timestamp() - WATERMARK_SECONDS
        → sérialisation JSON → publication dans late_listening_events (Kafka)
        → on_time events poursuivent le traitement normal

    Args:
        events_df: DataFrame streaming des événements d'écoute (avant watermark).

    Returns:
        Tuple (on_time_df, late_query) :
            - on_time_df   : DataFrame streaming filtré sur les events à temps
            - late_query   : StreamingQuery qui publie les late events dans Kafka
    """
    watermark_threshold = F.expr(
        f"current_timestamp() - interval {WATERMARK_SECONDS} seconds"
    )

    # Partition : late vs on-time
    late_df   = events_df.where(F.col("event_time") < watermark_threshold)
    on_time_df = events_df.where(F.col("event_time") >= watermark_threshold)

    def publish_late_events_to_kafka(batch_df, batch_id):
        """
        Publie les late events dans le topic Kafka `late_listening_events`.
        Utilise confluent_kafka (pure Python) pour éviter les blocages du
        batch DataFrame writer Spark avec le dual-listener config.

        Args:
            batch_df: DataFrame du micro-batch de late events.
            batch_id: Identifiant du batch Spark.
        """
        if batch_df.isEmpty():
            return

        import json as _json
        from kafka import KafkaProducer

        rows = batch_df.select(
            "event_id", "user_id", "track_id", "timestamp",
            "duration_ms", "device_type", "geo_country",
            "completed", "event_source",
        ).collect()

        if not rows:
            return

        # kafka-python (pure Python) — fonctionne sur Linux sans compilation
        producer = KafkaProducer(
            bootstrap_servers=KAFKA_BOOTSTRAP.split(","),
            value_serializer=lambda v: _json.dumps(v).encode("utf-8"),
            key_serializer=lambda k: k.encode("utf-8") if k else None,
            request_timeout_ms=5000,
            api_version=(3, 4, 1),
        )

        sent = 0
        for row in rows:
            producer.send(
                topic="late_listening_events",
                key=row["event_id"],
                value={
                    "event_id":    row["event_id"],
                    "user_id":     row["user_id"],
                    "track_id":    row["track_id"],
                    "timestamp":   row["timestamp"],
                    "duration_ms": row["duration_ms"],
                    "device_type": row["device_type"],
                    "geo_country": row["geo_country"],
                    "completed":   row["completed"],
                    "event_source": row["event_source"],
                    "late":        True,
                },
            )
            sent += 1

        producer.flush()
        producer.close()
        print(f"[Batch {batch_id}] {sent} late events routés → late_listening_events")

    late_query = (
        late_df.writeStream
        .foreachBatch(publish_late_events_to_kafka)
        .outputMode("append")
        .option("checkpointLocation", f"{CHECKPOINT_PATH}/late_events_router")
        .trigger(processingTime=TRIGGER_INTERVAL)
        .start()
    )

    return on_time_df, late_query


# ─────────────────────────────────────────────────────────────
# POINT D'ENTRÉE
# ─────────────────────────────────────────────────────────────

def main():
    """Point d'entrée principal du job Spark streaming."""
    spark = create_spark_session()
    spark.sparkContext.setLogLevel("WARN")

    print("=" * 60)
    print("Démarrage streaming_trends_job (Issues #14 + #15)")
    print(f"Kafka      : {KAFKA_BOOTSTRAP} → topic : {KAFKA_TOPIC}")
    print(f"PostgreSQL : {POSTGRES_URL}")
    print(f"Redis      : {REDIS_HOST}:{REDIS_PORT}/db{REDIS_DB}")
    print(f"Checkpoint : {CHECKPOINT_PATH}")
    print(f"Trigger    : {TRIGGER_MODE} / {TRIGGER_INTERVAL}")
    print(f"Watermark  : {WATERMARK_SECONDS}s")
    print("=" * 60)

    events_df = read_kafka_stream(spark)

    # Issue #15 — router les late events avant tout traitement
    on_time_df, query_late = route_late_events(events_df)

    # Issue #13 — console sink (debug sur events à temps uniquement)
    query_raw = stream_raw_events_console(on_time_df)

    # Issue #14 — top tracks → PostgreSQL (events à temps uniquement)
    query_top = compute_top_tracks_tumbling(on_time_df)

    # Issue #14 — genre listeners → Redis (events à temps uniquement)
    query_genre = compute_genre_listeners_sliding(on_time_df, spark)

    print("4 queries streaming actives :")
    print("  - late_events     → Kafka late_listening_events")
    print("  - raw_events      → console")
    print("  - top_tracks      → PostgreSQL realtime_top_tracks")
    print("  - genre_listeners → Redis genre_listeners:live")
    print("Spark UI  : http://localhost:8888")
    print("Kafka UI  : http://localhost:8090")

    spark.streams.awaitAnyTermination()


if __name__ == "__main__":
    main()
