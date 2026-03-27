"""
agent/react_agent.py
Gerçek ReAct döngüsü — LLM araçları çağırır, Spark gerçekten yeniden
yapılandırılır, sonuçlar gözlemlenir ve bir sonraki karara beslenir.

Bu dosya, projedeki en kritik fark:
  - Önceki sürüm: if-elif karar ağacı, simüle edilmiş etkiler
  - Bu sürüm: LLM thought→action→observation döngüsü,
              Redis'ten gerçek metrikler, Spark'a gerçek config yazımı

Kullanım:
    python agent/react_agent.py
    python agent/react_agent.py --max-steps 10 --model llama-3.3-70b-versatile
"""

import argparse
import json
import os
import re
import sys
import time
import sqlite3
from datetime import datetime
from typing import Any

import redis as redis_lib
from groq import Groq

REDIS_HOST     = os.environ.get("REDIS_HOST", "localhost")
REDIS_PORT     = int(os.environ.get("REDIS_PORT", "6379"))
METRICS_KEY    = "pipeline:metrics:current"
HISTORY_KEY    = "pipeline:metrics:history"
CONFIG_KEY     = "pipeline:config"
DB_PATH        = "results/decisions.db"


# ══════════════════════════════════════════════════════════════════════════════
# ARAÇLAR — her biri gerçek iş yapıyor
# ══════════════════════════════════════════════════════════════════════════════

class PipelineTools:
    """
    Agent'ın çağırabileceği araçlar.
    Her araç Redis veya SQLite üzerinden gerçek veriyle çalışır.
    """

    def __init__(self, redis_client: redis_lib.Redis):
        self.r = redis_client
        os.makedirs("results", exist_ok=True)
        self._init_db()

    def _init_db(self):
        conn = sqlite3.connect(DB_PATH)
        conn.execute("""
            CREATE TABLE IF NOT EXISTS decisions (
                id            INTEGER PRIMARY KEY AUTOINCREMENT,
                timestamp     TEXT,
                action_type   TEXT,
                params        TEXT,
                before_state  TEXT,
                after_state   TEXT,
                latency_delta INTEGER,
                throughput_delta INTEGER
            )
        """)
        conn.commit()
        conn.close()

    # ── Araç 1: Mevcut metrikleri oku ────────────────────────────────────────
    def get_metrics(self) -> dict:
        """
        Redis'ten Spark'ın yazdığı güncel pipeline metriklerini döndür.
        Bu veri gerçek zamanlı — Spark her batch'te günceller.
        """
        raw = self.r.get(METRICS_KEY)
        if not raw:
            return {"error": "Henüz metrik yok. Spark pipeline başlatıldı mı?"}
        m = json.loads(raw)
        # Özet oluştur — LLM'e gönderilecek kısım
        return {
            "timestamp":           m["timestamp"],
            "anomaly_rate":        m["anomaly_rate"],
            "anomaly_count":       m["anomaly_count"],
            "total_zones":         m["total_zones"],
            "max_surge":           m["max_surge"],
            "avg_fare":            m["avg_fare"],
            "processing_latency_ms": m["processing_latency_ms"],
            "spark_partitions":    m["spark_partitions"],
            "batch_interval_sec":  m["batch_interval_sec"],
            "situation_dist":      m["situation_dist"],
            "top_anomalies":       m["top_anomalies"][:3],  # ilk 3 yeterli
        }

    # ── Araç 2: Geçmiş trendleri oku ─────────────────────────────────────────
    def get_history(self, n: int = 5) -> list:
        """
        Son N batch'in metrik geçmişini döndür.
        Trend analizi için — latency artıyor mu, anomali oranı düşüyor mu?
        """
        raw_list = self.r.lrange(HISTORY_KEY, 0, n - 1)
        history = []
        for raw in raw_list:
            m = json.loads(raw)
            history.append({
                "timestamp":      m["timestamp"],
                "anomaly_rate":   m["anomaly_rate"],
                "latency_ms":     m["processing_latency_ms"],
                "partitions":     m["spark_partitions"],
            })
        return history

    # ── Araç 3: Spark partition sayısını değiştir ─────────────────────────────
    def scale_spark_partitions(self, n: int) -> dict:
        """
        Spark'ın shuffle partition sayısını değiştir.
        Değişiklik Redis üzerinden ConfigWatcher'a iletilir,
        Spark bir sonraki batch'te uygular.

        Bu etki GERÇEK — Spark gerçekten yeniden yapılandırılır.
        Etkiyi görmek için get_metrics() ile sonraki batch'i gözlemle.
        """
        if n < 1 or n > 128:
            return {"error": f"Geçersiz partition sayısı: {n}. 1-128 arası olmalı."}

        # Mevcut config'i al
        raw = self.r.get(CONFIG_KEY)
        cfg = json.loads(raw) if raw else {}
        old_partitions = cfg.get("spark_partitions", 8)

        cfg["spark_partitions"] = n
        cfg["_updated_at"]      = datetime.utcnow().isoformat()
        cfg["_updated_by"]      = "react_agent"

        self.r.set(CONFIG_KEY, json.dumps(cfg))

        return {
            "status":          "applied",
            "old_partitions":  old_partitions,
            "new_partitions":  n,
            "note":            "Spark ConfigWatcher'ı 5s içinde algılar. Etkiyi görmek için get_metrics() çağır."
        }

    # ── Araç 4: Batch interval'ı değiştir ────────────────────────────────────
    def set_batch_interval(self, seconds: int) -> dict:
        """
        Spark mikro-batch süresini değiştir.
        Düşük interval = daha sık işleme = düşük latency, yüksek CPU.
        Yüksek interval = seyrek işleme = yüksek latency, düşük CPU.
        """
        if seconds < 5 or seconds > 300:
            return {"error": f"Geçersiz interval: {seconds}. 5-300 arası olmalı."}

        raw = self.r.get(CONFIG_KEY)
        cfg = json.loads(raw) if raw else {}
        old = cfg.get("batch_interval_sec", 30)

        cfg["batch_interval_sec"] = seconds
        cfg["_updated_at"]        = datetime.utcnow().isoformat()
        self.r.set(CONFIG_KEY, json.dumps(cfg))

        return {
            "status": "applied",
            "old_interval_sec": old,
            "new_interval_sec": seconds,
        }

    # ── Araç 5: Karar sonucunu kontrol et ────────────────────────────────────
    def check_result(self, wait_seconds: int = 35) -> dict:
        """
        Son yapılan konfigürasyon değişikliğinin etkisini ölç.
        wait_seconds: Spark'ın yeni batch'i işlemesi için bekleme süresi.

        Gerçek etki: partition sayısı arttıysa latency düşer (veya artabilir).
        Bu fark gerçek Spark ölçümüdür.
        """
        print(f"  [check_result] {wait_seconds}s bekleniyor...")
        time.sleep(wait_seconds)

        raw = self.r.get(METRICS_KEY)
        if not raw:
            return {"error": "Metrik henüz güncellenmedi."}

        m = json.loads(raw)
        return {
            "timestamp":             m["timestamp"],
            "processing_latency_ms": m["processing_latency_ms"],
            "anomaly_rate":          m["anomaly_rate"],
            "spark_partitions":      m["spark_partitions"],
            "batch_interval_sec":    m["batch_interval_sec"],
            "note":                  "Bu gerçek ölçüm — Spark'ın raporladığı batch süresi."
        }

    # ── Araç 6: Alert gönder ──────────────────────────────────────────────────
    def send_alert(self, severity: str, message: str) -> dict:
        """Operasyon ekibine alert logla (gerçek sistemde webhook/email olur)."""
        alert = {
            "timestamp": datetime.utcnow().isoformat(),
            "severity":  severity,
            "message":   message,
        }
        self.r.lpush("pipeline:alerts", json.dumps(alert))
        self.r.ltrim("pipeline:alerts", 0, 49)
        print(f"  [ALERT/{severity}] {message}")
        return {"status": "sent", "alert": alert}

    # ── Araç 7: Konfigürasyonu geri al ───────────────────────────────────────
    def rollback_config(self) -> dict:
        """Spark konfigürasyonunu güvenli varsayılanlara döndür."""
        default = {
            "spark_partitions":   8,
            "batch_interval_sec": 30,
            "cache_enabled":      False,
            "_updated_at":        datetime.utcnow().isoformat(),
            "_updated_by":        "react_agent_rollback",
        }
        self.r.set(CONFIG_KEY, json.dumps(default))
        return {"status": "rolled_back", "config": default}

    # ── Araç kaydedici ────────────────────────────────────────────────────────
    def log_decision(self, action_type: str, params: dict,
                     before: dict, after: dict):
        """Her ajanın kararını SQLite'a kaydet — evaluation için."""
        lat_delta = (
            before.get("processing_latency_ms", 0)
            - after.get("processing_latency_ms", 0)
        )
        thr_delta = 0   # throughput hesabı evaluation katmanında

        conn = sqlite3.connect(DB_PATH)
        conn.execute("""
            INSERT INTO decisions
            (timestamp, action_type, params, before_state, after_state,
             latency_delta, throughput_delta)
            VALUES (?,?,?,?,?,?,?)
        """, (
            datetime.utcnow().isoformat(),
            action_type,
            json.dumps(params),
            json.dumps(before),
            json.dumps(after),
            lat_delta,
            thr_delta,
        ))
        conn.commit()
        conn.close()


# ══════════════════════════════════════════════════════════════════════════════
# REACT AGENT
# ══════════════════════════════════════════════════════════════════════════════

SYSTEM_PROMPT = """You are an Agentic Data Pipeline Controller for a ride-sharing platform.
You monitor a real Apache Spark Structured Streaming pipeline and take actions to optimize it.

You have access to these tools:
- get_metrics()                        : Get current pipeline metrics from Redis
- get_history(n)                       : Get last N batch metrics for trend analysis
- scale_spark_partitions(n)            : Change Spark shuffle partitions (1-128)
- set_batch_interval(seconds)          : Change Spark micro-batch interval (5-300s)
- check_result(wait_seconds)           : Wait and measure the effect of your last action
- send_alert(severity, message)        : Send operational alert (LOW/MEDIUM/HIGH/CRITICAL)
- rollback_config()                    : Revert to safe defaults

IMPORTANT: Your actions have REAL effects on a running Spark pipeline.
scale_spark_partitions() actually reconfigures Spark — verify with check_result().

Respond in this EXACT format (no markdown, no backticks):

Thought: <your reasoning — what do you observe, what should you do?>
Action: <tool_name>
Action Input: <json parameters or {}>
Observation: <filled in by system>

When done:
Final Answer: <summary of what you did and measured improvements>

Rules:
- Always call get_metrics() first to understand the current state
- After scaling, always call check_result(wait_seconds=40) to measure actual impact
- IMPORTANT: Spark batch interval is 30s. Always wait at least 40 seconds with check_result so a new batch completes
- Log your decisions with specific numbers
- Max 12 steps
"""


class ReActAgent:

    def __init__(self, model: str = "llama-3.3-70b-versatile",
                 max_steps: int = 10):
        api_key = os.environ.get("GROQ_API_KEY")
        if not api_key:
            raise EnvironmentError(
                "\n❌ GROQ_API_KEY bulunamadı!\n"
                "   export GROQ_API_KEY=gsk_xxxxxxxxxx\n"
            )
        self.client    = Groq(api_key=api_key)
        self.model     = model
        self.max_steps = max_steps
        self.r         = redis_lib.Redis(host=REDIS_HOST, port=REDIS_PORT,
                                         decode_responses=True)
        self.tools     = PipelineTools(self.r)
        self.history   = []     # (role, content) listesi

        # Araç isim → çağırma fonksiyonu haritası
        self._dispatch = {
            "get_metrics":             lambda p: self.tools.get_metrics(),
            "get_history":             lambda p: self.tools.get_history(
                                           int(p.get("n", 5))),
            "scale_spark_partitions":  lambda p: self.tools.scale_spark_partitions(
                                           int(p.get("n", 8))),
            "set_batch_interval":      lambda p: self.tools.set_batch_interval(
                                           int(p.get("seconds", 30))),
            "check_result":            lambda p: self.tools.check_result(
                                           int(p.get("wait_seconds", 40))),
            "send_alert":              lambda p: self.tools.send_alert(
                                           p.get("severity", "LOW"),
                                           p.get("message", "")),
            "rollback_config":         lambda p: self.tools.rollback_config(),
        }

    # ── LLM çağrısı ───────────────────────────────────────────────────────────
    def _call_llm(self, user_content: str) -> str:
        messages = [{"role": "system", "content": SYSTEM_PROMPT}]
        messages += [{"role": r, "content": c} for r, c in self.history]
        messages.append({"role": "user", "content": user_content})

        resp = self.client.chat.completions.create(
            model=self.model,
            messages=messages,
            temperature=0.2,
            max_tokens=1024,
            stop=["Observation:"],   # LLM, gözlemi kendisi yazmasın
        )
        return resp.choices[0].message.content.strip()

    # ── Çıktı parse ───────────────────────────────────────────────────────────
    def _parse(self, text: str) -> dict:
        if "Final Answer:" in text:
            return {"type": "final",
                    "answer": text.split("Final Answer:")[-1].strip()}

        action_match = re.search(r"Action:\s*(\w+)", text)
        input_match  = re.search(r"Action Input:\s*(\{.*?\})", text, re.DOTALL)

        if not action_match:
            return {"type": "error", "message": "Action bulunamadı."}

        action = action_match.group(1).strip()
        params = {}
        if input_match:
            try:
                params = json.loads(input_match.group(1))
            except json.JSONDecodeError:
                pass

        return {"type": "action", "action": action, "params": params}

    # ── Araç yürütücü ─────────────────────────────────────────────────────────
    def _execute(self, action: str, params: dict) -> str:
        handler = self._dispatch.get(action)
        if not handler:
            return json.dumps({"error": f"Bilinmeyen araç: '{action}'"})
        try:
            result = handler(params)
            return json.dumps(result, ensure_ascii=False, indent=2)
        except Exception as e:
            return json.dumps({"error": str(e)})

    # ── Ana döngü ─────────────────────────────────────────────────────────────
    def run(self, task: str) -> dict:
        print("=" * 60)
        print("[ReAct Agent] Başlatılıyor...")
        print(f"  Model:     {self.model}")
        print(f"  Max adım:  {self.max_steps}")
        print("=" * 60)

        t_start        = time.time()
        before_metrics = None
        steps_log      = []

        # LLM'e görevi ver
        user_input = task
        self.history = []

        for step in range(1, self.max_steps + 1):
            print(f"\n── Adım {step}/{self.max_steps} ──────────────────────────")

            # LLM çağır
            llm_out = self._call_llm(user_input)
            print(f"LLM:\n{llm_out}")

            # Mesaj geçmişine ekle
            self.history.append(("assistant", llm_out))

            # Parse et
            parsed = self._parse(llm_out)

            if parsed["type"] == "final":
                print(f"\n[ReAct Agent] Final Answer:\n{parsed['answer']}")
                elapsed = time.time() - t_start
                return {
                    "status":        "completed",
                    "final_answer":  parsed["answer"],
                    "steps":         step,
                    "elapsed_sec":   round(elapsed, 2),
                    "steps_log":     steps_log,
                    "before":        before_metrics,
                }

            elif parsed["type"] == "action":
                action = parsed["action"]
                params = parsed["params"]
                print(f"Araç: {action}({params})")

                # İlk get_metrics çağrısında başlangıç durumunu kaydet
                if action == "get_metrics" and before_metrics is None:
                    obs_raw = self._execute(action, params)
                    before_metrics = json.loads(obs_raw)
                    observation = obs_raw
                else:
                    observation = self._execute(action, params)

                print(f"Gözlem: {observation[:200]}...")

                step_entry = {
                    "step":        step,
                    "action":      action,
                    "params":      params,
                    "observation": observation[:500],
                }
                steps_log.append(step_entry)

                # Bir sonraki LLM çağrısına gözlemi ekle
                user_input = f"Observation: {observation}"
                self.history.append(("user", user_input))

            else:
                # Format hatası — LLM'i düzelt
                user_input = (
                    "Observation: Lütfen belirtilen formatı kullan:\n"
                    "Thought: ...\nAction: ...\nAction Input: {...}"
                )
                self.history.append(("user", user_input))

        # Max adıma ulaşıldı
        elapsed = time.time() - t_start
        return {
            "status":      "max_steps_reached",
            "steps":       self.max_steps,
            "elapsed_sec": round(elapsed, 2),
            "steps_log":   steps_log,
            "before":      before_metrics,
        }


# ── CLI ───────────────────────────────────────────────────────────────────────

def main():
    parser = argparse.ArgumentParser()
    parser.add_argument("--max-steps", type=int, default=10)
    parser.add_argument("--model",     default="llama-3.3-70b-versatile")
    parser.add_argument("--task",
                        default=(
                            "Analyze the current pipeline performance. "
                            "Identify bottlenecks and optimize Spark configuration "
                            "to reduce processing latency and anomaly response time. "
                            "Measure the actual improvement after each change."
                        ))
    args = parser.parse_args()

    agent  = ReActAgent(model=args.model, max_steps=args.max_steps)
    result = agent.run(args.task)

    print("\n" + "=" * 60)
    print("SONUÇ")
    print("=" * 60)
    print(f"Durum   : {result['status']}")
    print(f"Adım    : {result['steps']}")
    print(f"Süre    : {result['elapsed_sec']}s")

    os.makedirs("results", exist_ok=True)
    out_path = f"results/agent_run_{datetime.now().strftime('%Y%m%d_%H%M%S')}.json"
    with open(out_path, "w") as f:
        json.dump(result, f, indent=2, ensure_ascii=False)
    print(f"Sonuç   : {out_path}")


if __name__ == "__main__":
    main()