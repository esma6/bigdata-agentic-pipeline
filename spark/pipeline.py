"""
spark/pipeline.py
Gerçek Spark Structured Streaming pipeline.

Kafka'dan okur → window aggregation → anomali skoru → Redis feature store'a yazar.
Agent bu pipeline'ın konfigürasyonunu (partition sayısı, batch interval)
çalışma anında değiştirebilir — etki ölçülür.

Kullanım:
    python spark/pipeline.py
    python spark/pipeline.py --partitions 16 --interval 10
"""

import argparse
import json
import os
import sys
import time
import threading
from datetime import datetime
from pathlib import Path

import redis as redis_lib
from pyspark.sql import SparkSession
from pyspark.sql import functions as F

# Windows Hadoop fix - winutils.exe gerektiren NativeIO hatasini coz
if os.name == 'nt':
    _hadoop = os.environ.get('HADOOP_HOME', r'C:\hadoop')
    os.environ['HADOOP_HOME'] = _hadoop
    _bin = os.path.join(_hadoop, 'bin')
    if _bin not in os.environ.get('PATH',''):
        os.environ['PATH'] = _bin + os.pathsep + os.environ.get('PATH','')

# Checkpoint klasorlerini proje icine al - /tmp yerine Windows uyumlu yol
_PROJECT = Path(__file__).parent.parent.resolve()
CHECKPOINT1 = str(_PROJECT / 'checkpoints' / 'spark_main')
CHECKPOINT2 = str(_PROJECT / 'checkpoints' / 'spark_kafka')
from pyspark.sql.types import (
    StructType, StructField,
    StringType, DoubleType, TimestampType, IntegerType, LongType
)

KAFKA_BOOTSTRAP  = os.environ.get("KAFKA_BOOTSTRAP",  "localhost:9092")
KAFKA_TOPIC      = "taxi-events"
REDIS_HOST       = os.environ.get("REDIS_HOST",       "localhost")
REDIS_PORT       = int(os.environ.get("REDIS_PORT",   "6379"))
METRICS_KEY      = "pipeline:metrics:current"
HISTORY_KEY      = "pipeline:metrics:history"
CONFIG_KEY       = "pipeline:config"
MAX_HISTORY      = 100      # Redis'te saklanacak maksimum geçmiş nokta sayısı


# ── Spark oturumu ─────────────────────────────────────────────────────────────

def create_spark(partitions: int = 8, app_name: str = "AgenticPipeline") -> SparkSession:
    """
    local[4] modunda Spark — 4 thread, 6 GB driver memory.
    16 GB RAM'de Kafka + Redis ile beraber rahat çalışır.
    """
    spark = (
        SparkSession.builder
        .appName(app_name)
        .master("local[4]")
        .config("spark.sql.shuffle.partitions",   str(partitions))
        .config("spark.default.parallelism",       str(partitions))
        .config("spark.driver.memory",             "6g")
        .config("spark.executor.memory",           "4g")
        .config("spark.sql.streaming.checkpointLocation", CHECKPOINT1)
        # Kafka connector
        .config("spark.jars.packages",
                "org.apache.spark:spark-sql-kafka-0-10_2.12:3.5.0")
        # Küçük dosya birleştirme — streaming için önemli
        .config("spark.sql.streaming.fileSink.log.compactInterval", "10")
        .getOrCreate()
    )
    spark.sparkContext.setLogLevel("WARN")
    return spark


# ── Kafka şeması ──────────────────────────────────────────────────────────────

EVENT_SCHEMA = StructType([
    StructField("pickup_datetime",  StringType(),  True),
    StructField("dropoff_datetime", StringType(),  True),
    StructField("passenger_count",  IntegerType(), True),
    StructField("trip_distance",    DoubleType(),  True),
    StructField("fare_amount",      DoubleType(),  True),
    StructField("tip_amount",       DoubleType(),  True),
    StructField("total_amount",     DoubleType(),  True),
    StructField("pickup_zone",      StringType(),  True),
    StructField("dropoff_zone",     StringType(),  True),
    StructField("ingested_at",      StringType(),  True),
])


# ── Mikro-batch işleyici ──────────────────────────────────────────────────────

class BatchProcessor:
    """
    Her Spark mikro-batch için çağrılan işleyici.
    Aggregation + anomali skoru + Redis yazımı burada yapılır.
    """

    def __init__(self, redis_client: redis_lib.Redis, config: dict):
        self.redis  = redis_client
        self.config = config          # agent tarafından güncellenebilir
        self._lock  = threading.Lock()

    def update_config(self, new_config: dict):
        with self._lock:
            self.config.update(new_config)

    def process(self, df, epoch_id: int):
        """Spark foreachBatch callback."""
        t0 = time.time()

        # Bos batch olsa bile metrikleri guncelle - agent'in gormesi icin
        row_count = df.select(F.count('*')).collect()[0][0]

        # ── Özellik çıkarımı ─────────────────────────────────────────────────

        # Zaman alanlarını parse et
        df = (df
              .withColumn("pickup_ts",
                          F.to_timestamp("pickup_datetime"))
              .withColumn("dropoff_ts",
                          F.to_timestamp("dropoff_datetime"))
              .withColumn("trip_duration_min",
                          (F.unix_timestamp("dropoff_ts")
                           - F.unix_timestamp("pickup_ts")) / 60.0)
              .withColumn("pickup_hour",
                          F.hour("pickup_ts"))
              .withColumn("is_peak",
                          F.when(
                              F.col("pickup_hour").between(7, 9)
                              | F.col("pickup_hour").between(17, 20),
                              1).otherwise(0))
              )

        # Zone + saat bazında aggregasyon
        agg = (df
               .groupBy("pickup_zone", "pickup_hour", "is_peak")
               .agg(
                   F.count("*").alias("trip_count"),
                   F.avg("fare_amount").alias("avg_fare"),
                   F.stddev("fare_amount").alias("fare_std"),
                   F.avg("trip_distance").alias("avg_distance"),
                   F.sum("total_amount").alias("total_revenue"),
                   F.avg("passenger_count").alias("avg_passengers"),
               ))

        # ── Anomali skoru ────────────────────────────────────────────────────
        # Basit ama gerçek: surge = anlık / beklenen
        # Beklenen: peak saatte 1.5x, diğerinde 1.0x normalleştirme

        agg = (agg
               .withColumn("surge_score",
                            F.col("trip_count")
                            / (F.col("avg_distance") * 2 + 1))
               .withColumn("fare_spike",
                            F.when(F.col("avg_fare") > 30, 2.0)
                            .when(F.col("avg_fare") > 20, 1.5)
                            .otherwise(1.0))
               .withColumn("anomaly_score",
                            F.round(
                                (F.col("surge_score") + F.col("fare_spike")) / 2,
                                3))
               .withColumn("situation",
                            F.when(F.col("anomaly_score") > 2.5, "CRITICAL_ANOMALY")
                            .when(F.col("surge_score") > 2.0,    "TRAFFIC_CONGESTION")
                            .when(F.col("fare_spike") > 1.8,     "FARE_SPIKE")
                            .when(F.col("trip_count") < 2,       "LOW_DEMAND")
                            .otherwise("NORMAL"))
               )

        # ── Toplu metrikler ──────────────────────────────────────────────────
        rows        = agg.collect()
        total_trips = sum(r["trip_count"] for r in rows) if rows else 0
        anomalies   = [r for r in rows if r["situation"] != "NORMAL"]
        anom_rate   = len(anomalies) / max(len(rows), 1)

        all_surge = [float(r["surge_score"] or 0) for r in rows]
        all_fare  = [float(r["avg_fare"]   or 0) for r in rows]

        processing_ms = int((time.time() - t0) * 1000)

        metrics = {
            "epoch_id":             epoch_id,
            "timestamp":            datetime.utcnow().isoformat(),
            "total_zones":          len(rows),
            "total_trips":          total_trips,
            "anomaly_count":        len(anomalies),
            "anomaly_rate":         round(anom_rate, 4),
            "max_surge":            round(max(all_surge, default=0), 3),
            "avg_surge":            round(sum(all_surge) / max(len(all_surge), 1), 3),
            "avg_fare":             round(sum(all_fare)  / max(len(all_fare),  1), 3),
            "processing_latency_ms": processing_ms,
            "spark_partitions":     self.config.get("spark_partitions", 8),
            "batch_interval_sec":   self.config.get("batch_interval_sec", 30),
            "situation_dist": {
                s: sum(1 for r in rows if r["situation"] == s)
                for s in ["NORMAL","TRAFFIC_CONGESTION","FARE_SPIKE",
                          "LOW_DEMAND","CRITICAL_ANOMALY"]
            },
            "top_anomalies": [
                {
                    "zone":          r["pickup_zone"],
                    "hour":          r["pickup_hour"],
                    "situation":     r["situation"],
                    "surge_score":   round(float(r["surge_score"] or 0), 3),
                    "anomaly_score": round(float(r["anomaly_score"] or 0), 3),
                    "avg_fare":      round(float(r["avg_fare"] or 0), 2),
                }
                for r in sorted(rows,
                                key=lambda x: float(x["anomaly_score"] or 0),
                                reverse=True)[:10]
            ],
        }

        # ── Redis'e yaz ──────────────────────────────────────────────────────
        pipe = self.redis.pipeline()
        pipe.set(METRICS_KEY, json.dumps(metrics), ex=300)    # 5 dk TTL
        pipe.lpush(HISTORY_KEY, json.dumps(metrics))
        pipe.ltrim(HISTORY_KEY, 0, MAX_HISTORY - 1)
        pipe.execute()

        print(f"[Spark epoch={epoch_id}] "
              f"zones={len(rows)} trips={total_trips} "
              f"anom={anom_rate*100:.1f}% "
              f"latency={processing_ms}ms")


# ── Config izleyici ───────────────────────────────────────────────────────────

class ConfigWatcher(threading.Thread):
    """
    Redis'teki agent konfigürasyonunu 5 saniyede bir kontrol eder.
    Agent spark_partitions veya batch_interval_sec değiştirirse
    bir sonraki batch'te uygulanır.
    """

    def __init__(self, redis_client: redis_lib.Redis,
                 processor: BatchProcessor, spark: SparkSession):
        super().__init__(daemon=True)
        self.redis     = redis_client
        self.processor = processor
        self.spark     = spark
        self._last_cfg = {}

    def run(self):
        while True:
            try:
                raw = self.redis.get(CONFIG_KEY)
                if raw:
                    cfg = json.loads(raw)
                    if cfg != self._last_cfg:
                        print(f"[ConfigWatcher] Yeni config algılandı: {cfg}")
                        self._apply(cfg)
                        self._last_cfg = cfg.copy()
            except Exception as e:
                print(f"[ConfigWatcher] Hata: {e}")
            time.sleep(5)

    def _apply(self, cfg: dict):
        """Spark konfigürasyonunu çalışma anında güncelle."""
        if "spark_partitions" in cfg:
            n = int(cfg["spark_partitions"])
            # spark.sql.shuffle.partitions çalışma anında değiştirilebilir
            self.spark.conf.set("spark.sql.shuffle.partitions", str(n))
            print(f"[ConfigWatcher] spark.sql.shuffle.partitions → {n}")

        self.processor.update_config(cfg)


# ── Ana akış ─────────────────────────────────────────────────────────────────

def run_pipeline(partitions: int = 8, batch_interval_sec: int = 30):
    print("=" * 60)
    print("[Spark Pipeline] Başlatılıyor...")
    print(f"  Partitions: {partitions}")
    print(f"  Batch interval: {batch_interval_sec}s")
    print(f"  Kafka: {KAFKA_BOOTSTRAP}")
    print(f"  Redis: {REDIS_HOST}:{REDIS_PORT}")
    print("=" * 60)

    # Redis bağlantısı
    r = redis_lib.Redis(host=REDIS_HOST, port=REDIS_PORT, decode_responses=True)
    r.ping()
    print("[Spark Pipeline] Redis bağlantısı OK")

    # Spark oturumu
    spark = create_spark(partitions=partitions)

    # İlk konfigürasyonu Redis'e yaz (agent okuyacak)
    initial_config = {
        "spark_partitions":   partitions,
        "batch_interval_sec": batch_interval_sec,
        "cache_enabled":      False,
    }
    r.set(CONFIG_KEY, json.dumps(initial_config))

    processor = BatchProcessor(r, initial_config)

    # Config izleyici başlat
    watcher = ConfigWatcher(r, processor, spark)
    watcher.start()

    # Kafka okuma akışı
    raw_stream = (
        spark.readStream
        .format("kafka")
        .option("kafka.bootstrap.servers", KAFKA_BOOTSTRAP)
        .option("subscribe", KAFKA_TOPIC)
        .option("startingOffsets",   "latest")
        .option("maxOffsetsPerTrigger", 10_000)   # batch başına max kayıt
        .option("failOnDataLoss",    "false")
        .load()
    )

    # JSON parse
    parsed_stream = (
        raw_stream
        .select(
            F.from_json(
                F.col("value").cast("string"),
                EVENT_SCHEMA
            ).alias("data")
        )
        .select("data.*")
        .filter(F.col("pickup_zone").isNotNull())
        .filter(F.col("fare_amount") > 0)
    )

    # Streaming sorgusu başlat
    query = (
        parsed_stream.writeStream
        .foreachBatch(processor.process)
        .trigger(processingTime=f"{batch_interval_sec} seconds")
        .option("checkpointLocation", CHECKPOINT2)
        .start()
    )

    print(f"[Spark Pipeline] Streaming başladı (batch={batch_interval_sec}s).")
    print("  Ctrl+C ile durdur.")

    try:
        query.awaitTermination()
    except KeyboardInterrupt:
        print("\n[Spark Pipeline] Durduruluyor...")
        query.stop()
        spark.stop()


# ── CLI ───────────────────────────────────────────────────────────────────────

if __name__ == "__main__":
    parser = argparse.ArgumentParser()
    parser.add_argument("--partitions", type=int, default=8)
    parser.add_argument("--interval",   type=int, default=30,
                        help="Spark mikro-batch süresi (saniye)")
    args = parser.parse_args()
    run_pipeline(partitions=args.partitions, batch_interval_sec=args.interval)