# Agentic Big Data Pipeline Optimizer

NYC Taxi veri akışı üzerinde çalışan, Apache Spark Structured Streaming pipeline'ını gerçek zamanlı olarak izleyen ve LLM tabanlı ReAct Agent ile otonom optimizasyon yapan akademik bir sistemdir.

---

## Sistemin Kısa Özeti

Sistem üç temel soruya yanıt arar:

1. **Big Data pipeline'ı bir LLM agent ile gerçek zamanlı optimize edilebilir mi?**
2. **Agent'ın kararları ölçülebilir performans iyileşmesi sağlıyor mu?**
3. **ReAct döngüsü (Düşün → Harekete Geç → Gözlemle) gerçek bir sistem üzerinde çalışıyor mu?**

Deneysel sonuçlar: Agent, Spark pipeline latency'sini ortalama **%20.9** iyileştirdi (1146 ms → 842 ms). Kararlar 9 adımda, 129 saniyede, tamamen otonom olarak alındı.

---

## Mimari

```
NYC Taxi Parquet (~50 MB)
        |
        v
  Kafka Producer  ──────────────────►  Kafka Topic (taxi-events, 4 partition)
                                                |
                                                v
                                   Spark Structured Streaming
                                   - Window aggregation
                                   - Surge score hesaplama
                                   - Anomali tespiti
                                   - Her 30 saniyede batch
                                                |
                                    ┌───────────┴───────────┐
                                    v                       v
                               Redis Feature Store    Metrics History
                               (pipeline:metrics)     (pipeline:metrics:history)
                                    |
                                    v
                           ReAct Agent (LLM)
                           Thought → Action → Observation
                           ┌─────────────────────────────┐
                           │ get_metrics()               │
                           │ scale_spark_partitions(n)   │
                           │ set_batch_interval(sec)     │
                           │ check_result(wait_sec)      │
                           │ get_history(n)              │
                           │ send_alert(severity, msg)   │
                           │ rollback_config()           │
                           └─────────────────────────────┘
                                    |
                                    v
                           Evaluation (Baseline vs Agent)
                           results/paper_table.json
```

---

## Teknoloji Yığını

| Katman | Teknoloji | Neden Bu? |
|--------|-----------|-----------|
| Veri kaynağı | NYC Taxi 2024 Parquet | Gerçek, büyük ölçekli, zaman serisi |
| Mesaj kuyruğu | Apache Kafka 7.5 (Docker) | Gerçek streaming broker, production standarı |
| Stream işleme | PySpark 3.5 Structured Streaming | Gerçek dağıtık işlem; local[4] modunda çalışır |
| Feature store | Redis 7.2 | Düşük gecikme, agent ile Spark arasında köprü |
| LLM | Groq llama-3.3-70b-versatile | Ücretsiz API, düşük latency |
| Agent paradigması | ReAct (Reason + Act) | Döngüsel karar, gözlem geri bildirimi |
| Değerlendirme | SQLite + Python | Reproducible, offline analiz |

---

## ReAct Agent Nasıl Çalışır?

Klasik bir LLM çağrısı tek yönlüdür: soru → cevap. ReAct döngüsü bunu kapalı bir geri besleme halkasına dönüştürür:

```
Thought:     "Latency 1784ms, yüksek. Partition artırmalıyım."
Action:      scale_spark_partitions
Input:       {"n": 16}

[Spark ConfigWatcher, 5 saniye içinde algılar ve uygular]

Observation: {"latency_ms": 1448, "spark_partitions": 16}

Thought:     "Latency düştü ama hâlâ yüksek. Batch interval'ı da artırayım."
Action:      set_batch_interval
Input:       {"seconds": 45}

[Spark yeni interval'la batch işlemeye başlar]

Observation: {"latency_ms": 1088, "batch_interval_sec": 45}

Thought:     "İyileşme %39. Takım bilgilendirilmeli."
Action:      send_alert
Input:       {"severity": "LOW", "message": "Pipeline optimized, latency -39%"}

Final Answer: "Processing latency 1784ms'den 1088ms'e düşürüldü."
```

Kritik fark: `check_result()` aracı gerçekten bekler ve Redis'ten Spark'ın yazdığı yeni metriği okur. Sayı simülasyon değil, Spark'ın `processing_latency_ms` alanından gelir.

---

## Agent'ın Araçları

| Araç | Parametre | Ne Yapar |
|------|-----------|----------|
| `get_metrics()` | — | Redis'ten güncel Spark metriklerini okur |
| `get_history(n)` | n: int | Son n batch'in trend verisini döndürür |
| `scale_spark_partitions(n)` | n: 1-128 | Spark shuffle partition sayısını değiştirir; ConfigWatcher 5s içinde uygular |
| `set_batch_interval(seconds)` | 5-300 | Spark mikro-batch süresini değiştirir |
| `check_result(wait_seconds)` | 35-70 | Bekler ve yeni Spark batch metriğini ölçer |
| `send_alert(severity, message)` | LOW/MEDIUM/HIGH/CRITICAL | Redis'e alert yazar; gerçek sistemde webhook/email olur |
| `rollback_config()` | — | Spark'ı güvenli varsayılanlara döndürür (8 partition, 30s) |

---

## Ölçülen Metrikler

### Spark'tan Gelen Metrikler (Redis üzerinden)

| Metrik | Açıklama |
|--------|----------|
| `processing_latency_ms` | Spark'ın bir batch'i işlemesi için harcadığı süre (ms) |
| `anomaly_rate` | Anomali olarak işaretlenen zone-saat kombinasyonu oranı |
| `anomaly_count` | Anomali sayısı |
| `total_zones` | O batch'te işlenen zone sayısı |
| `max_surge` | En yüksek surge skoru (talep/ortalama talep oranı) |
| `avg_fare` | Ortalama yolculuk ücreti (USD) |
| `spark_partitions` | Aktif partition sayısı |
| `batch_interval_sec` | Mevcut batch aralığı |
| `situation_dist` | NORMAL / TRAFFIC_CONGESTION / FARE_SPIKE / LOW_DEMAND / CRITICAL_ANOMALY dağılımı |

### Evaluation Metrikleri

| Metrik | Baseline | With Agent | İyileşme |
|--------|----------|------------|---------|
| Processing latency (ort.) | 1146 ms | 842 ms | **%20.9** |
| P95 latency | 1317 ms | — | — |
| Config response time | ∞ (manuel) | ~102 sn | otomatik |
| Decisions per run | 0 | 8-9 adım | otonom |
| Optimization runs | — | 4 çalıştırma | tutarlı |

*Gerçek deney sonuçları: 4 agent çalıştırması, 1 baseline ölçümü, NYC Taxi 2024-01 verisi*

---

## Ön Gereksinimler

### Donanım
- **RAM:** 16 GB (minimum 12 GB boş)
- **Disk:** 5 GB boş alan (Kafka, Spark JAR'ları, veri)
- **İşletim sistemi:** Windows 10/11, macOS 12+, Ubuntu 20.04+

### Bellek Dağılımı

| Bileşen | Kullanım |
|---------|---------|
| Kafka + Zookeeper | ~2 GB |
| Redis | ~256 MB |
| Spark local[4] | ~6 GB |
| Agent + Python | ~1 GB |
| İşletim sistemi | ~3 GB |
| **Toplam** | **~12 GB** |

### Yazılım Gereksinimleri

1. **Docker Desktop** — https://www.docker.com/products/docker-desktop
   - Kurulum sonrası: Settings → Resources → Memory → 10 GB

2. **Java 11 veya 17** (Spark için zorunlu)
   ```bash
   # Windows (Temurin önerilir)
   # https://adoptium.net adresinden indir
   java -version  # Kurulu mu kontrol et
   
   # macOS
   brew install openjdk@17
   
   # Ubuntu
   sudo apt install openjdk-17-jdk
   ```

3. **winutils.exe** (Sadece Windows için)
   ```bash
   mkdir C:\hadoop\bin
   curl -L -o C:\hadoop\bin\winutils.exe https://github.com/cdarlint/winutils/raw/master/hadoop-3.3.5/bin/winutils.exe
   curl -L -o C:\hadoop\bin\hadoop.dll   https://github.com/cdarlint/winutils/raw/master/hadoop-3.3.5/bin/hadoop.dll
   ```

4. **Python 3.10+**
   ```bash
   python --version  # 3.10 veya üzeri olmalı
   ```

---

## Kurulum

### 1. Sanal ortam ve kütüphaneler

```bash
cd agentic_pipeline

python -m venv venv

# Windows
venv\Scripts\activate

# macOS / Linux
source venv/bin/activate

pip install -r requirements.txt
```

### 2. Groq API anahtarı

https://console.groq.com adresinden ücretsiz hesap aç, API anahtarı oluştur.

```bash
# Windows (her terminal açışında)
set GROQ_API_KEY=gsk_xxxxxxxxxxxxxxxxxx
set HADOOP_HOME=C:\hadoop

# macOS / Linux
export GROQ_API_KEY=gsk_xxxxxxxxxxxxxxxxxx
```

> **İpucu:** Windows'ta kalıcı yapmak için: Başlat → "Ortam Değişkenleri" → Kullanıcı değişkenleri → Yeni.

### 3. NYC Taxi verisini indir

```bash
python kafka/producer.py --download
```

`data/yellow_tripdata_2024-01.parquet` (~50 MB, 2.8 milyon kayıt) indirilir.

---

## Çalıştırma — Adım Adım

Sistem üç ayrı terminal gerektirir. **Sıra önemlidir** — her katman bir öncekine bağımlıdır.

### Terminal 1 — Altyapıyı başlat

```bash
cd agentic_pipeline
venv\Scripts\activate          # Windows
# source venv/bin/activate     # macOS/Linux

docker-compose up -d
```

Kontrol:
```bash
docker-compose ps
```

Beklenen çıktı — tüm servisler `healthy` olmalı:
```
NAME         STATUS
zookeeper    running (healthy)
kafka        running (healthy)   0.0.0.0:9092->9092/tcp
redis        running (healthy)   0.0.0.0:6379->6379/tcp
kafka-ui     running             0.0.0.0:8080->8080/tcp
```

Kafka UI'yi tarayıcıda açabilirsin: http://localhost:8080

### Terminal 1 — Spark pipeline'ı başlat

Docker hazır olduktan sonra aynı terminalde:

```bash
set HADOOP_HOME=C:\hadoop      # Sadece Windows
python spark/pipeline.py --partitions 8 --interval 30
```

Başarılı başlangıç:
```
[Spark Pipeline] Başlatılıyor...
[Spark Pipeline] Redis bağlantısı OK
[Spark Pipeline] Streaming başladı (batch=30s).
```

İlk veri gelince (Terminal 2'yi başlattıktan sonra):
```
[Spark epoch=1] zones=134 trips=3659 anom=73.9% latency=4575ms
[Spark epoch=2] zones=156 trips=4102 anom=71.2% latency=1840ms
```

### Terminal 2 — Veri akışını başlat

```bash
cd agentic_pipeline
venv\Scripts\activate
python kafka/producer.py --rate 300 --max 999999
```

Bu komut NYC Taxi verisini saniyede 300 kayıt ile Kafka'ya yazar. Spark bu veriyi 30 saniyede bir okuyup işler.

> **Not:** `--max 999999` yerine `--max 50000` ile daha kısa test yapabilirsin. Producer bittiğinde Spark boş batch görür; yeniden başlatmak için komutu tekrar çalıştır.

### Terminal 3 — Agent'ı çalıştır

Spark terminalinde en az iki `[Spark epoch=N]` satırı göründükten sonra:

```bash
cd agentic_pipeline
venv\Scripts\activate
set GROQ_API_KEY=gsk_xxxxxxxxxxxxxxxxxx
set HADOOP_HOME=C:\hadoop
python agent/react_agent.py --max-steps 10
```

Agent ~90-130 saniye çalışır. Çıktıda her adımın Thought → Action → Observation zincirini görürsün.

---

## Evaluation

### Baseline ölçümü (agent olmadan)

Agent'siz 2 dakika Spark'ı izler, latency ve anomaly rate'i kaydeder:

```bash
python evaluation/evaluator.py --mode baseline --duration 120
```

### Agent ölçümü

Bir agent çalıştırması yapar ve sonucu veritabanına kaydeder:

```bash
python evaluation/evaluator.py --mode agent
```

### Karşılaştırma tablosu

Baseline ve agent çalıştırmalarını karşılaştırır, makale tablosunu üretir:

```bash
python evaluation/evaluator.py --mode report
```

Çıktı:
```
======================================================================
MAKALE TABLOSU — Agent vs. Baseline
======================================================================
Metrik                  Baseline (no agent)    With Agent    İyileşme
----------------------------------------------------------------------
Latency (ms)            1146.2                 842           +20.9%
Anomaly Rate (%)        78.83                  83.12         -9.76pp
Partitions              10                     64            auto-tuned
Response Time (s)       inf (no agent)         129.78        automated
======================================================================
```

Rapor dosyası: `results/paper_table.json`

---

## Proje Yapısı

```
agentic_pipeline/
├── docker-compose.yml          # Kafka, Zookeeper, Redis, Kafka UI
├── requirements.txt            # Python bağımlılıkları
├── README.md                   # Bu dosya
│
├── kafka/
│   └── producer.py             # NYC Taxi Parquet → Kafka topic
│
├── spark/
│   └── pipeline.py             # Kafka → Spark Structured Streaming → Redis
│
├── agent/
│   └── react_agent.py          # ReAct döngüsü + 7 araç
│
├── evaluation/
│   └── evaluator.py            # Baseline vs Agent karşılaştırması
│
├── data/                       # NYC Taxi Parquet (indirildikten sonra)
├── results/                    # Agent çalıştırma logları, makale tablosu
├── checkpoints/                # Spark checkpoint (otomatik oluşur)
└── agent_logs/                 # LLM karar logları
```

---

## Sorun Giderme

### Docker başlamıyor
Docker Desktop uygulamasının çalıştığından emin ol (sistem tepsisinde balina ikonu).

### Kafka "NodeExists" hatası
Eski Zookeeper kaydı kalmış. Volume'larla birlikte sil:
```bash
docker-compose down -v
docker-compose up -d
```

### Spark "NativeIO" hatası (Windows)
`winutils.exe` eksik veya `HADOOP_HOME` set edilmemiş:
```bash
set HADOOP_HOME=C:\hadoop
```

### Spark Python worker crash
PySpark 3.5 + Python 3.12 uyumsuzluğu. `pipeline.py`'de `df.rdd.isEmpty()` yerine `df.count() == 0` kullanıldığından bu hata giderilmiştir.

### Agent "Metrik yok" hatası
Spark henüz Redis'e yazmamış. Spark terminalinde `[Spark epoch=N]` görünene kadar bekle.

### Agent timestamp değişmiyor
Kafka'da yeni veri yok. Producer'ı çalıştır:
```bash
python kafka/producer.py --rate 300 --max 50000
```

### LLM format hatası
`agent/react_agent.py` içinde model değiştir:
```python
model="mixtral-8x7b-32768"
```

### Evaluation modül hatası
```bash
ModuleNotFoundError: No module named 'agent'
```
`evaluation/evaluator.py`'nin başına ekle:
```python
import sys, os
sys.path.insert(0, os.path.dirname(os.path.dirname(os.path.abspath(__file__))))
```

---

## Akademik Katkı

Bu proje üç iddiayı kanıtlar:

**1. Gerçek Big Data:** Mock değil, gerçek teknolojiler.
- 2.8 milyon NYC Taxi kaydı (Parquet formatı)
- Apache Kafka ile gerçek streaming (4 partition, saniyede 300-1000 kayıt)
- Spark Structured Streaming ile pencere tabanlı aggregation ve anomali skoru
- Her karar Redis'te timestamp ile kaydedilir

**2. Gerçek Agentic AI:** If-elif değil, LLM karar döngüsü.
- LLM her adımda `Thought → Action → Observation` zinciri kurar
- `scale_spark_partitions()` çağrısı Spark'ı gerçekten yeniden yapılandırır
- `check_result()` gerçekten bekler ve Spark'ın yazdığı yeni latency'yi okur
- Agent, denediği konfigürasyonun işe yaramadığını görerek geri döner

**3. Ölçülebilir etki:** Sayılar gerçek Spark ölçümlerinden gelir.
- Baseline: 1146 ms ortalama latency (agent müdahalesi yok)
- With Agent: 842 ms ortalama latency (4 çalıştırma ortalaması)
- İyileşme: %20.9 latency azalması, 129 saniyede, otonom

| Özellik | Önceki Yaklaşım | Bu Sistem |
|---------|-----------------|-----------|
| Karar mekanizması | if-elif kural ağacı | LLM ReAct döngüsü |
| Spark etkisi | `int(gain * 200)` formülü | Gerçek `spark.conf.set()` |
| Metrikler | Rastgele üretilen sayılar | Redis'ten canlı Spark verisi |
| Geri besleme | Yok | Her eylem sonrası ölçüm |
| Reproducibility | Her çalıştırmada farklı | Aynı veri, aynı ortam |

---

## Hızlı Başlangıç (Özet)

```bash
# 1. Docker Desktop'ı aç (sistem tepsisinden)

# Terminal 1
cd agentic_pipeline && venv\Scripts\activate
set HADOOP_HOME=C:\hadoop
docker-compose up -d && docker-compose ps   # hepsi healthy mi?
python spark/pipeline.py --partitions 8 --interval 30

# Terminal 2 (Spark epoch=1 göründükten sonra)
cd agentic_pipeline && venv\Scripts\activate
python kafka/producer.py --rate 300 --max 999999

# Terminal 3 (Spark epoch=2 göründükten sonra)
cd agentic_pipeline && venv\Scripts\activate
set GROQ_API_KEY=gsk_xxxxxxxxxxxxxxxxxx
set HADOOP_HOME=C:\hadoop
python agent/react_agent.py --max-steps 10

# Evaluation
python evaluation/evaluator.py --mode baseline --duration 120
python evaluation/evaluator.py --mode agent
python evaluation/evaluator.py --mode report
```