# Kurulum ve Calistirma Rehberi

Bu proje gercek Big Data teknolojileri kullanir:
- Apache Kafka (Docker) — gercek streaming broker
- Apache Spark Structured Streaming — gercek dagitik islem
- Redis — gercek feature store
- Groq LLM (llama-3.3-70b) — ReAct dongusu icin

---

## On Kosal: 16 GB RAM Bellek Plani

| Bilesem         | Bellek Kullanimi |
|-----------------|-----------------|
| Kafka + ZK      | ~2 GB           |
| Redis           | ~256 MB         |
| Spark local[4]  | ~6 GB           |
| Agent + Python  | ~1 GB           |
| Isletim sistemi | ~3 GB           |
| **Toplam**      | **~12 GB**      |

---

## ADIM 1: Ön gereksinimler

### Docker Desktop kur
- https://www.docker.com/products/docker-desktop
- Ayarlar: Resources → Memory: 10 GB

### Java 11 kur (Spark icin)
```bash
# Windows - chocolatey ile
choco install openjdk11

# Mac
brew install openjdk@11

# Ubuntu
sudo apt install openjdk-11-jdk
```

### Python 3.10+ kur
```bash
python --version  # 3.10 veya uzeri olmali
```

---

## ADIM 2: Sanal ortam ve kutuphaneler

```bash
# Proje klasoru
cd agentic_pipeline

python -m venv venv

# Windows
venv\Scripts\activate

# Mac/Linux
source venv/bin/activate

pip install -r requirements.txt
```

---

## ADIM 3: Kafka ve Redis'i Docker ile calistir

```bash
docker-compose up -d

# Kontrol et — hepsi 'healthy' olmali
docker-compose ps
```

Beklenen cikti:
```
NAME         STATUS              PORTS
zookeeper    running (healthy)   2181/tcp
kafka        running (healthy)   0.0.0.0:9092->9092/tcp
redis        running (healthy)   0.0.0.0:6379->6379/tcp
kafka-ui     running             0.0.0.0:8080->8080/tcp
```

Kafka UI: http://localhost:8080

---

## ADIM 4: Groq API anahtari

https://console.groq.com adresinden ucretsiz API anahtari al.

```bash
# Windows
set GROQ_API_KEY=gsk_xxxxxxxxxxxxxxxxxx


# Mac/Linux
export GROQ_API_KEY=gsk_xxxxxxxxxxxxxxxxxx
```

---

## ADIM 5: NYC Taxi verisini indir

```bash
python kafka/producer.py --download
```

~50 MB Parquet dosyasi indirilir: `data/yellow_tripdata_2024-01.parquet`

---

## ADIM 6: Calistirma — 3 terminal acilmali

### Terminal 1: Spark Streaming Pipeline

```bash
python spark/pipeline.py --partitions 8 --interval 30
```

Beklenen cikti:
```
[Spark Pipeline] Baslatiliyor...
[Spark Pipeline] Redis baglantisi OK
[Spark Pipeline] Streaming basladi (batch=30s).
```

### Terminal 2: Kafka Producer (veri akisi)

```bash
python kafka/producer.py --rate 1000 --file data/yellow_tripdata_2024-01.parquet
```

Bu komut NYC Taxi verisini Kafka'ya saniyede 1000 kayit ile aktarir.

### Terminal 3: Agent veya Evaluation

**Agent'i calistir:**
```bash
python agent/react_agent.py --max-steps 10
```

Agent ciktisi soyle gorunur:
```
── Adim 1/10 ──────────────────
LLM:
Thought: I should first check the current pipeline metrics to understand the state.
Action: get_metrics
Action Input: {}
Arac: get_metrics({})
Gozlem: {"anomaly_rate": 0.32, "processing_latency_ms": 1840, ...}

── Adim 2/10 ──────────────────
LLM:
Thought: Anomaly rate is high (32%) and latency is 1840ms. I should scale partitions.
Action: scale_spark_partitions
Action Input: {"n": 16}
...

── Adim 3/10 ──────────────────
LLM:
Thought: I scaled partitions. Let me wait and measure the actual effect.
Action: check_result
Action Input: {"wait_seconds": 35}
[check_result] 35s bekleniyor...
Gozlem: {"processing_latency_ms": 1240, ...}  ← GERCEK SPARK OLCUMU
```

---

## ADIM 7: Makale icin evaluation

### Baseline (agent olmadan) olcu:
```bash
python evaluation/evaluator.py --mode baseline --duration 120
```

### Agent ile olcu:
```bash
python evaluation/evaluator.py --mode agent
```

### Karsilastirma tablosu olustur:
```bash
python evaluation/evaluator.py --mode report
```

Cikti ornegi:
```
======================================================================
MAKALE TABLOSU — Agent vs. Baseline
======================================================================
Metrik                       Baseline (no agent)    With Agent             Iyilesme
----------------------------------------------------------------------
Latency (ms)                 1840                   1240                   +32.6%
Anomaly Rate (%)             28.40                  18.20                  +10.20pp
Partitions                   8                      16                     auto-tuned
Response Time (s)            inf (no agent)         12.4                   automated
======================================================================
```

---

## Mimari Farki: Neden Gercek Agent?

| Eski Proje            | Bu Proje                                          |
|-----------------------|---------------------------------------------------|
| if-elif karar agaci   | LLM Thought -> Action -> Observation dongusu      |
| Simulasyon etkiler    | Gercek Spark conf degisimi, gercek olcum           |
| Mock Spark            | Spark local[4] + gercek Kafka streaming            |
| Sabit metrikler       | Redis'ten canli metrikler, her 30s guncellenir     |
| Tek adim LLM          | Cok adimli dongu, eylem sonucu gozlemlenir         |

---

## Sorun Giderme

### Kafka baslayamiyor
```bash
docker-compose down -v
docker-compose up -d
```

### Spark bellek hatasi
`spark/pipeline.py` icinde:
```python
.config("spark.driver.memory", "4g")   # 6g yerine 4g yap
```

### LLM format hatasi
`agent/react_agent.py` icinde model degistir:
```python
model="mixtral-8x7b-32768"   # alternatif Groq modeli
```

### Redis baglantisi reddedildi
```bash
docker-compose restart redis
```

---

## Makale Katkisi Ozeti

Bu proje su iddiayi kanıtlar:
1. **Gercek Big Data:** NYC Taxi Parquet, Kafka, Spark Structured Streaming
2. **Gercek Agentic:** ReAct dongusu, araçlar, geri besleme, dongusel karar
3. **Olculebilir etki:** Agent oncesi/sonrasi latency ve anomali orani, gercek Spark metriği
4. **Reproducible:** Ayni veri + ayni ortam = ayni sonuclar
