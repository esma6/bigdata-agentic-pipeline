"""
kafka/producer.py
NYC Taxi Parquet verisini Kafka'ya akıtan gerçek producer.

Kullanım:
    python kafka/producer.py --file data/yellow_tripdata_2024-01.parquet
    python kafka/producer.py --file data/yellow_tripdata_2024-01.parquet --rate 2000

Veriyi indirmek için:
    python kafka/producer.py --download
"""

import argparse
import json
import time
import sys
import os
from datetime import datetime

# kafka-python yerine confluent-kafka kullanıyoruz — daha kararlı
from confluent_kafka import Producer
from confluent_kafka.admin import AdminClient, NewTopic

KAFKA_BOOTSTRAP = os.environ.get("KAFKA_BOOTSTRAP", "localhost:9092")
TOPIC_NAME      = "taxi-events"
TOPIC_PARTITIONS = 4        # Spark partition sayısıyla uyumlu başlangıç


# ── Topic yönetimi ────────────────────────────────────────────────────────────

def ensure_topic(bootstrap: str, topic: str, partitions: int):
    """Topic yoksa oluştur."""
    admin = AdminClient({"bootstrap.servers": bootstrap})
    existing = admin.list_topics(timeout=10).topics

    if topic not in existing:
        print(f"[Producer] Topic '{topic}' oluşturuluyor ({partitions} partition)...")
        result = admin.create_topics([
            NewTopic(topic, num_partitions=partitions, replication_factor=1)
        ])
        for t, fut in result.items():
            try:
                fut.result()
                print(f"[Producer] Topic '{t}' oluşturuldu.")
            except Exception as e:
                print(f"[Producer] Topic oluşturma hatası: {e}")
    else:
        existing_parts = len(existing[topic].partitions)
        print(f"[Producer] Topic '{topic}' zaten var ({existing_parts} partition).")


# ── Veri indirme ──────────────────────────────────────────────────────────────

def download_nyc_taxi(output_dir: str = "data"):
    """NYC Taxi 2024 Ocak verisini indir (~50 MB Parquet)."""
    os.makedirs(output_dir, exist_ok=True)
    url  = "https://d37ci6vzurychx.cloudfront.net/trip-data/yellow_tripdata_2024-01.parquet"
    path = os.path.join(output_dir, "yellow_tripdata_2024-01.parquet")

    if os.path.exists(path):
        print(f"[Producer] Veri zaten mevcut: {path}")
        return path

    print(f"[Producer] İndiriliyor: {url}")
    import urllib.request

    def progress(block_num, block_size, total_size):
        downloaded = block_num * block_size
        pct = min(100, downloaded / total_size * 100) if total_size > 0 else 0
        print(f"\r  {pct:.1f}% ({downloaded/1e6:.1f} MB)", end="", flush=True)

    urllib.request.urlretrieve(url, path, progress)
    print(f"\n[Producer] İndirildi: {path}")
    return path


# ── Mesaj üretici ─────────────────────────────────────────────────────────────

def delivery_report(err, msg):
    """Confluent Kafka callback — hata varsa logla."""
    if err:
        print(f"[Producer] Teslimat hatası: {err}", file=sys.stderr)


def stream_parquet(file_path: str, rate_per_sec: int = 1000,
                   max_records: int = None):
    """
    Parquet dosyasını satır satır Kafka'ya yaz.

    rate_per_sec: saniyede kaç kayıt gönderilsin
    max_records:  None = dosyanın tamamı
    """
    import pandas as pd

    print(f"[Producer] Parquet yükleniyor: {file_path}")
    df = pd.read_parquet(file_path)

    # Sütunları standartlaştır (NYC Taxi zaman içinde sütun adlarını değiştirdi)
    col_map = {
        "tpep_pickup_datetime":  "pickup_datetime",
        "tpep_dropoff_datetime": "dropoff_datetime",
        "PULocationID":          "pickup_zone",
        "DOLocationID":          "dropoff_zone",
    }
    df = df.rename(columns={k: v for k, v in col_map.items() if k in df.columns})

    # Sadece gerekli sütunlar
    keep = ["pickup_datetime", "dropoff_datetime", "passenger_count",
            "trip_distance", "fare_amount", "tip_amount", "total_amount",
            "pickup_zone", "dropoff_zone"]
    df = df[[c for c in keep if c in df.columns]].dropna()

    if max_records:
        df = df.head(max_records)

    total     = len(df)
    batch_ms  = 1000 / rate_per_sec      # her kayıt arasındaki ms
    sent      = 0
    t_start   = time.time()

    print(f"[Producer] {total:,} kayıt → Kafka ({rate_per_sec}/sn)")

    producer = Producer({
        "bootstrap.servers": KAFKA_BOOTSTRAP,
        "queue.buffering.max.messages": 100_000,
        "queue.buffering.max.ms": 50,
        "batch.num.messages": 500,
        "compression.type": "snappy",
        "acks": 1,                  # latency < güvenilirlik (stream için makul)
    })

    ensure_topic(KAFKA_BOOTSTRAP, TOPIC_NAME, TOPIC_PARTITIONS)

    for _, row in df.iterrows():
        # Tarih-zaman alanlarını str'e çevir (JSON serileştirme)
        record = {}
        for col, val in row.items():
            if hasattr(val, "isoformat"):
                record[col] = val.isoformat()
            elif hasattr(val, "item"):        # numpy scalar
                record[col] = val.item()
            else:
                record[col] = val

        record["ingested_at"] = datetime.utcnow().isoformat()

        # Partition key: pickup_zone — aynı zone aynı partition'a gitsin
        key = str(record.get("pickup_zone", "0"))

        producer.produce(
            TOPIC_NAME,
            key=key.encode(),
            value=json.dumps(record).encode(),
            callback=delivery_report,
        )
        producer.poll(0)    # callback'leri işle, bloklamadan

        sent += 1

        # Hız kontrolü
        elapsed     = time.time() - t_start
        expected_ms = sent * batch_ms
        actual_ms   = elapsed * 1000
        if expected_ms > actual_ms:
            time.sleep((expected_ms - actual_ms) / 1000)

        if sent % 5000 == 0:
            rps = sent / max(elapsed, 0.001)
            print(f"  {sent:,}/{total:,} ({rps:.0f} rec/s)")

    producer.flush(timeout=30)
    elapsed = time.time() - t_start
    print(f"[Producer] Tamamlandı: {sent:,} kayıt, {elapsed:.1f}s, "
          f"{sent/elapsed:.0f} rec/s ortalama")
    return sent


# ── CLI ───────────────────────────────────────────────────────────────────────

def main():
    parser = argparse.ArgumentParser(description="NYC Taxi → Kafka Producer")
    parser.add_argument("--file",     default="data/yellow_tripdata_2024-01.parquet")
    parser.add_argument("--rate",     type=int, default=1000,
                        help="Saniyede gönderilecek kayıt sayısı")
    parser.add_argument("--max",      type=int, default=None,
                        help="Maksimum kayıt (test için sınırla)")
    parser.add_argument("--download", action="store_true",
                        help="Veriyi önce indir")
    args = parser.parse_args()

    if args.download or not os.path.exists(args.file):
        args.file = download_nyc_taxi()

    stream_parquet(args.file, rate_per_sec=args.rate, max_records=args.max)


if __name__ == "__main__":
    main()
