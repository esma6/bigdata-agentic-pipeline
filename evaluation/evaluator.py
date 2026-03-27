"""
evaluation/evaluator.py
Akademik makale için with-agent vs without-agent karşılaştırması.

Ölçülen metrikler:
  - Processing latency (ms): Spark'ın her batch için harcadığı süre
  - Anomaly response time: Anomali tespit → aksiyon arasındaki gecikme
  - Throughput (kayıt/sn): Birim zamanda işlenen kayıt sayısı
  - Anomaly rate trend: Agent müdahalesiyle oran düşüyor mu?
  - Configuration adaptation: Agent kaç kez doğru konfigürasyon seçti?

Kullanım:
    python evaluation/evaluator.py --mode baseline    # sadece Spark, agent yok
    python evaluation/evaluator.py --mode agent       # ReAct agent ile
    python evaluation/evaluator.py --mode compare     # ikisini karşılaştır
    python evaluation/evaluator.py --mode report      # makale tablosu üret
"""

import argparse
import json
import os
import sqlite3
import time
import statistics
from datetime import datetime, timedelta

import redis as redis_lib

REDIS_HOST   = os.environ.get("REDIS_HOST", "localhost")
REDIS_PORT   = int(os.environ.get("REDIS_PORT", "6379"))
METRICS_KEY  = "pipeline:metrics:current"
HISTORY_KEY  = "pipeline:metrics:history"
CONFIG_KEY   = "pipeline:config"
DB_PATH      = "results/decisions.db"
EVAL_DB      = "results/evaluation.db"


# ── Veritabanı ────────────────────────────────────────────────────────────────

def init_eval_db():
    os.makedirs("results", exist_ok=True)
    conn = sqlite3.connect(EVAL_DB)
    conn.execute("""
        CREATE TABLE IF NOT EXISTS runs (
            id           INTEGER PRIMARY KEY AUTOINCREMENT,
            run_id       TEXT,
            mode         TEXT,       -- 'baseline' or 'agent'
            timestamp    TEXT,
            duration_sec INTEGER,
            metrics      TEXT        -- JSON
        )
    """)
    conn.execute("""
        CREATE TABLE IF NOT EXISTS snapshots (
            id           INTEGER PRIMARY KEY AUTOINCREMENT,
            run_id       TEXT,
            mode         TEXT,
            epoch        INTEGER,
            timestamp    TEXT,
            latency_ms   INTEGER,
            anomaly_rate REAL,
            partitions   INTEGER,
            throughput   REAL
        )
    """)
    conn.commit()
    conn.close()


# ── Baseline ölçümü ───────────────────────────────────────────────────────────

def run_baseline(duration_sec: int = 120, sample_interval: int = 10) -> dict:
    """
    Agent olmadan pipeline'ı gözlemle.
    Spark varsayılan konfigürasyonla (8 partition, 30s batch) çalışır.
    """
    print(f"[Baseline] {duration_sec}s boyunca gözlemleniyor (agent yok)...")

    r       = redis_lib.Redis(host=REDIS_HOST, port=REDIS_PORT, decode_responses=True)
    run_id  = f"baseline_{datetime.now().strftime('%Y%m%d_%H%M%S')}"
    samples = []
    t_start = time.time()

    # Varsayılan konfigürasyona döndür
    default_cfg = {
        "spark_partitions":   8,
        "batch_interval_sec": 30,
        "cache_enabled":      False,
    }
    r.set(CONFIG_KEY, json.dumps(default_cfg))

    conn = sqlite3.connect(EVAL_DB)

    while time.time() - t_start < duration_sec:
        raw = r.get(METRICS_KEY)
        if raw:
            m = json.loads(raw)
            sample = {
                "timestamp":    m["timestamp"],
                "latency_ms":   m["processing_latency_ms"],
                "anomaly_rate": m["anomaly_rate"],
                "partitions":   m["spark_partitions"],
                "throughput":   m.get("total_trips", 0),
            }
            samples.append(sample)

            conn.execute("""
                INSERT INTO snapshots
                (run_id, mode, epoch, timestamp, latency_ms, anomaly_rate,
                 partitions, throughput)
                VALUES (?,?,?,?,?,?,?,?)
            """, (
                run_id, "baseline", len(samples),
                sample["timestamp"], sample["latency_ms"],
                sample["anomaly_rate"], sample["partitions"],
                sample["throughput"],
            ))
            conn.commit()
            print(f"  t={int(time.time()-t_start)}s "
                  f"latency={sample['latency_ms']}ms "
                  f"anom={sample['anomaly_rate']*100:.1f}%")

        time.sleep(sample_interval)

    conn.close()

    if not samples:
        return {"error": "Örneklem alınamadı. Spark çalışıyor mu?"}

    result = _aggregate_samples(samples)
    result["run_id"]   = run_id
    result["mode"]     = "baseline"
    result["duration"] = duration_sec
    result["samples"]  = len(samples)

    _save_run(run_id, "baseline", duration_sec, result)
    print(f"[Baseline] Tamamlandı: {len(samples)} örnek, "
          f"ort. latency={result['avg_latency_ms']}ms")
    return result


# ── Agent ölçümü ──────────────────────────────────────────────────────────────

def run_with_agent(duration_sec: int = 300) -> dict:
    """
    ReAct agent ile pipeline'ı çalıştır ve performansı ölç.
    Agent konfigürasyonu değiştirirken her batch kaydedilir.
    """
    print(f"[Agent Eval] ReAct agent ile {duration_sec}s çalışıyor...")

    import sys, os
    sys.path.insert(0, os.path.dirname(os.path.dirname(os.path.abspath(__file__))))
    from agent.react_agent import ReActAgent

    r      = redis_lib.Redis(host=REDIS_HOST, port=REDIS_PORT, decode_responses=True)
    run_id = f"agent_{datetime.now().strftime('%Y%m%d_%H%M%S')}"

    # Başlangıç snapshot
    before_raw = r.get(METRICS_KEY)
    before     = json.loads(before_raw) if before_raw else {}

    t_agent_start = time.time()

    # Agent'ı çalıştır
    agent  = ReActAgent(max_steps=10)
    result = agent.run(
        "Analyze current pipeline performance. "
        "Optimize Spark configuration to minimize processing latency. "
        "Measure and report actual improvements with specific numbers."
    )

    agent_elapsed = time.time() - t_agent_start

    # Sonrası snapshot — agent değişiklikleri uygulandıktan sonra bekle
    print(f"[Agent Eval] Agent tamamlandı ({agent_elapsed:.1f}s). "
          f"Sonuç ölçülüyor...")
    time.sleep(40)   # En az 1 batch

    after_raw = r.get(METRICS_KEY)
    after     = json.loads(after_raw) if after_raw else {}

    # SQLite'taki karar geçmişini oku
    decisions = _load_decisions()

    eval_result = {
        "run_id":               run_id,
        "mode":                 "agent",
        "agent_elapsed_sec":    round(agent_elapsed, 2),
        "agent_steps":          result.get("steps", 0),
        "agent_status":         result.get("status"),
        "before": {
            "latency_ms":   before.get("processing_latency_ms", 0),
            "anomaly_rate": before.get("anomaly_rate", 0),
            "partitions":   before.get("spark_partitions", 8),
        },
        "after": {
            "latency_ms":   after.get("processing_latency_ms", 0),
            "anomaly_rate": after.get("anomaly_rate", 0),
            "partitions":   after.get("spark_partitions", 8),
        },
        "improvements": {
            "latency_delta_ms": (
                before.get("processing_latency_ms", 0)
                - after.get("processing_latency_ms", 0)
            ),
            "latency_pct": _pct_change(
                before.get("processing_latency_ms", 1),
                after.get("processing_latency_ms", 1)
            ),
            "anomaly_rate_delta": (
                before.get("anomaly_rate", 0)
                - after.get("anomaly_rate", 0)
            ),
        },
        "decisions": decisions,
        "steps_log": result.get("steps_log", []),
    }

    _save_run(run_id, "agent", duration_sec, eval_result)
    return eval_result


# ── Karşılaştırma raporu ──────────────────────────────────────────────────────

def compare_and_report() -> dict:
    """Son baseline ve agent çalıştırmalarını karşılaştır. Makale tablosu üret."""
    conn  = sqlite3.connect(EVAL_DB)
    rows  = conn.execute(
        "SELECT run_id, mode, metrics FROM runs ORDER BY id DESC LIMIT 10"
    ).fetchall()
    conn.close()

    baseline_run = next((json.loads(r[2]) for r in rows if r[1] == "baseline"), None)
    agent_run    = next((json.loads(r[2]) for r in rows if r[1] == "agent"),    None)

    if not baseline_run or not agent_run:
        return {"error": "Hem baseline hem agent çalıştırması gerekli. "
                         "--mode baseline ve --mode agent komutlarını önce çalıştır."}

    # Makale için tablo satırı
    report = {
        "generated_at": datetime.now().isoformat(),
        "table": {
            "metric":                  ["Latency (ms)", "Anomaly Rate (%)",
                                        "Partitions", "Response Time (s)"],
            "without_agent_baseline":  [
                baseline_run.get("avg_latency_ms", "N/A"),
                round(baseline_run.get("avg_anomaly_rate", 0) * 100, 2),
                baseline_run.get("avg_partitions", 8),
                "inf (no agent)",
            ],
            "with_agent":              [
                agent_run.get("after", {}).get("latency_ms", "N/A"),
                round(agent_run.get("after", {}).get("anomaly_rate", 0) * 100, 2),
                agent_run.get("after", {}).get("partitions", "N/A"),
                agent_run.get("agent_elapsed_sec", "N/A"),
            ],
            "improvement": [
                f"{agent_run.get('improvements',{}).get('latency_pct', 0):+.1f}%",
                f"{agent_run.get('improvements',{}).get('anomaly_rate_delta', 0)*100:+.2f}pp",
                f"auto-tuned",
                "automated",
            ],
        },
        "agent_steps":  agent_run.get("agent_steps", 0),
        "raw_baseline": baseline_run,
        "raw_agent":    agent_run,
    }

    # Raporu dosyaya yaz
    report_path = "results/paper_table.json"
    with open(report_path, "w") as f:
        json.dump(report, f, indent=2, ensure_ascii=True)

    # Terminale güzel baskı
    print("\n" + "=" * 70)
    print("MAKALE TABLOSU — Agent vs. Baseline")
    print("=" * 70)
    print(f"{'Metrik':<28} {'Baseline (no agent)':<22} {'With Agent':<22} {'İyileşme'}")
    print("-" * 70)
    for i, metric in enumerate(report["table"]["metric"]):
        b = str(report["table"]["without_agent_baseline"][i])
        a = str(report["table"]["with_agent"][i])
        d = str(report["table"]["improvement"][i])
        print(f"{metric:<28} {b:<22} {a:<22} {d}")
    print("=" * 70)
    print(f"Agent adım sayısı: {report['agent_steps']}")
    print(f"Rapor: {report_path}")

    return report


# ── Yardımcılar ───────────────────────────────────────────────────────────────

def _aggregate_samples(samples: list) -> dict:
    latencies    = [s["latency_ms"]   for s in samples if s["latency_ms"] > 0]
    anom_rates   = [s["anomaly_rate"] for s in samples]
    partitions   = [s["partitions"]   for s in samples]
    throughputs  = [s["throughput"]   for s in samples]
    return {
        "avg_latency_ms":    round(statistics.mean(latencies),   1) if latencies   else 0,
        "p95_latency_ms":    round(sorted(latencies)[int(len(latencies)*0.95)], 1)
                             if latencies else 0,
        "avg_anomaly_rate":  round(statistics.mean(anom_rates),  4) if anom_rates  else 0,
        "avg_partitions":    round(statistics.mean(partitions),  1) if partitions  else 0,
        "avg_throughput":    round(statistics.mean(throughputs), 1) if throughputs else 0,
    }


def _pct_change(before: float, after: float) -> float:
    if before == 0:
        return 0
    return round((before - after) / before * 100, 2)


def _load_decisions() -> list:
    if not os.path.exists(DB_PATH):
        return []
    conn  = sqlite3.connect(DB_PATH)
    rows  = conn.execute(
        "SELECT timestamp, action_type, params, latency_delta "
        "FROM decisions ORDER BY id DESC LIMIT 20"
    ).fetchall()
    conn.close()
    return [{"ts": r[0], "action": r[1], "params": r[2],
             "latency_delta": r[3]} for r in rows]


def _save_run(run_id: str, mode: str, duration: int, metrics: dict):
    conn = sqlite3.connect(EVAL_DB)
    conn.execute(
        "INSERT INTO runs (run_id, mode, timestamp, duration_sec, metrics) "
        "VALUES (?,?,?,?,?)",
        (run_id, mode, datetime.now().isoformat(), duration, json.dumps(metrics))
    )
    conn.commit()
    conn.close()


# ── CLI ───────────────────────────────────────────────────────────────────────

def main():
    init_eval_db()

    parser = argparse.ArgumentParser()
    parser.add_argument("--mode", choices=["baseline","agent","compare","report"],
                        default="compare")
    parser.add_argument("--duration", type=int, default=120,
                        help="Gözlemleme süresi (saniye)")
    args = parser.parse_args()

    if args.mode == "baseline":
        result = run_baseline(duration_sec=args.duration)
        print(json.dumps(result, indent=2))

    elif args.mode == "agent":
        result = run_with_agent(duration_sec=args.duration)
        print(json.dumps(result, indent=2))

    elif args.mode in ("compare", "report"):
        result = compare_and_report()
        if "error" in result:
            print(f"Hata: {result['error']}")


if __name__ == "__main__":
    main()