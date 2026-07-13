# ⚡ Real-Time ML Feature Pipeline

> **What does this do?** It watches what users are doing *right now* (clicking, viewing, liking content) and instantly calculates useful numbers ("features") that a machine learning model can use — all in real time, no waiting overnight for batch jobs.

---

## 🤔 Why does this exist?

Imagine Netflix trying to recommend a show. If they use data from *yesterday's* batch job, they miss the fact that you just binge-watched 3 sci-fi episodes in the last hour. That's stale data, and stale data = bad recommendations.

This project fixes that. It computes features like:
- **"How often does this user click things?"** — updated every hour
- **"How engaging is this piece of content?"** — updated every 5 minutes
- **"What categories does this user love?"** — updated every hour, using a smart stream-table join

All of it happens in **seconds**, not hours.

---

## 🏗️ How it works (plain English)

```
User does stuff         Events flow          Flink crunches        Dashboard shows
(click, view, like) --> into Kafka --------> the numbers -------> live results
                                                  |
                                                  └--> feature-store (Kafka again)
```

There are 4 moving pieces:

| Piece | What it does |
|---|---|
| **Producer** | Pretends to be users — generates fake clicks, views, likes, shares |
| **Kafka** | The pipe that carries all the events around (like a very fast conveyor belt) |
| **Apache Flink** | The smart engine that reads events and computes features in real time |
| **Dashboard** | A live webpage where you can see the computed features updating |

---

## 🚀 Getting Started (seriously just 2 steps)

### What you need
- [Docker Desktop](https://www.docker.com/products/docker-desktop/) installed and running
- At least **6 GB of RAM** given to Docker (check Docker Desktop → Settings → Resources)

### Step 1 — Clone and start

```bash
git clone https://github.com/Dhanasirikoppisetti/realtime-feature-pipeline.git
cd realtime-feature-pipeline

# Copy the config template (defaults work fine out of the box)
cp .env.example .env

# Start everything!
docker-compose up --build -d
```

That's it. Docker will pull all the images and build the custom containers automatically.

### Step 2 — Wait for it to warm up

The first startup takes **3–5 minutes** (it downloads the Flink–Kafka connector JAR). Check if everything is running:

```bash
docker-compose ps
```

You want to see `(healthy)` next to every service. Once you do, open:

- 🌐 **Dashboard** → http://localhost:8501
- 🔧 **Flink Web UI** → http://localhost:8081

---

## 🖥️ Using the Dashboard

When you open http://localhost:8501 you'll see:

**Top row — Health Metrics:**
- 🕐 `click_rate Freshness` — how long ago the click_rate feature was last computed
- 🕐 `engagement_rate Freshness` — same but for engagement_rate
- ⚠️ `Late Events Dropped` — events that arrived too late for their window (should be ~8% of total)
- ⏱️ `Watermark Lag` — how far behind the processing is from real time (should stay under 35s)
- 📨 `Total Messages` — total feature updates received from Kafka

**Entity Viewer:**
Type any of these IDs into the search box to see their live features:

| Try this ID | What you'll see |
|---|---|
| `binge_0` | click_rate, avg_dwell_time, category_affinity scores |
| `news_2` | same features for a news-reader user |
| `user_5` | casual user features |
| `content_0` | engagement_rate for content piece #0 |

**Live Feed:**
A scrolling table of every feature update arriving from Kafka — you can watch the numbers change in real time.

---

## ⏱️ The Time Simulation Trick

Real 1-hour windows would take an hour to fire. We cheat a bit:

- Every **0.5 real seconds**, the simulation clock jumps forward by **30 simulated seconds**
- So **1 simulated hour = ~60 real seconds**
- **1-hour tumbling windows** close every ~60 seconds of real time
- **5-minute sliding window intervals** fire every ~5 real seconds

This means you can see window results within a couple of minutes instead of waiting hours.

---

## 📦 What's inside each folder

```
realtime-feature-pipeline/
│
├── 📄 docker-compose.yml       ← Runs everything with one command
├── 📄 .env.example             ← All config options, with explanations
├── 📄 submission.json          ← Test entity IDs for the evaluator
├── 📄 ANALYSIS.md              ← Written report: batch vs streaming trade-offs
│
├── 📁 scripts/
│   └── create-topics.sh        ← Creates the 3 Kafka topics on startup
│
├── 📁 producer/
│   ├── Dockerfile
│   └── producer.py             ← Simulates user events; ~8% are deliberately "late"
│
├── 📁 flink-job/
│   ├── Dockerfile              ← Flink + Python in one image
│   └── main.py                 ← The actual feature computation logic (PyFlink + SQL)
│
└── 📁 dashboard/
    ├── Dockerfile
    └── app.py                  ← Streamlit app that reads from Kafka and shows live data
```

---

## 🧠 The Features Explained

### Per-User Features (1-hour tumbling window)
Every hour of simulated time, Flink computes these *per user*:

| Feature | What it means | Example |
|---|---|---|
| `click_rate` | Out of all events this hour, what fraction were clicks? | `0.32` = 32% were clicks |
| `avg_dwell_time` | Average time (in ms) the user spent on content | `38500` = ~38 seconds average |
| `category_affinity_score_movies` | How many times did this user interact with movies? | `12` = 12 movie interactions |

### Per-Content Features (15-min sliding window, updates every 5 min)
Every 5 minutes, Flink computes these *per piece of content*:

| Feature | What it means | Example |
|---|---|---|
| `engagement_rate` | (likes + shares) ÷ views — is this content hitting? | `0.25` = 1 in 4 viewers engaged |

### Pipeline Metrics (real-time, per-event)
| Feature | What it means |
|---|---|
| `watermark_lag_ms` | How many milliseconds the Flink watermark is behind wall-clock time |
| `late_events_dropped` | Running count of events that arrived after their window closed |

---

## 🔍 Verifying it Works

After startup, run these to confirm everything is healthy:

```bash
# See all 3 topics
docker exec kafka kafka-topics --bootstrap-server kafka:29092 --list

# Confirm content-metadata is compacted
docker exec kafka kafka-topics --bootstrap-server kafka:29092 --describe --topic content-metadata

# Watch features flowing in real time (Ctrl+C to stop)
docker exec kafka kafka-console-consumer \
  --bootstrap-server kafka:29092 \
  --topic feature-store \
  --from-beginning

# See the producer generating events
docker logs -f producer

# See Flink detecting late events
docker logs -f flink-job | grep "LATE EVENT"
```

---

## 🛑 Stopping Everything

```bash
# Stop all containers (keeps data)
docker-compose down

# Stop AND delete all Kafka data (full reset)
docker-compose down -v
```

---

## ❓ Common Questions

**Q: The dashboard shows "Waiting for features…" — is something broken?**  
A: Features only appear after the first window closes. For tumbling 1-hour windows, wait about 60–90 real seconds after startup. Check `docker-compose ps` to make sure all services are `(healthy)`.

**Q: Why are some events "late"?**  
A: The producer deliberately makes ~8% of events late (35–90 seconds behind the simulation clock). This tests that Flink's watermarking correctly handles out-of-order data — a real-world scenario caused by network delays, retries, etc.

**Q: What's a watermark?**  
A: Think of it as Flink's way of saying "I'm pretty confident all events up to timestamp T have arrived now, so I'll close any windows ending before T." It lets Flink handle out-of-order events without waiting forever.

**Q: My windows aren't firing. What's wrong?**  
A: Usually means the simulation clock isn't advancing. Check `docker logs producer` — you should see events being printed. Then check `docker logs flink-job` for any errors.

**Q: Can I change the simulation speed?**  
A: Yes! Edit `.env` and change `SIMULATION_STEP_SECONDS` (higher = faster simulation) or `REAL_SLEEP_SECONDS` (lower = faster real time). Restart with `docker-compose up -d`.

---

## 🔧 All Config Options

| Variable | Default | What it controls |
|---|---|---|
| `BOOTSTRAP_SERVERS` | `kafka:29092` | Kafka address (don't change for Docker) |
| `SIMULATION_STEP_SECONDS` | `30` | Simulated seconds per tick |
| `REAL_SLEEP_SECONDS` | `0.5` | Real-world sleep between ticks |
| `LATE_EVENT_RATE` | `0.08` | Fraction of events that are late (8%) |
| `DASHBOARD_REFRESH_MS` | `2000` | Dashboard refresh rate in ms |
| `RANDOM_SEED` | `42` | For reproducible simulations |

---

*Built with Apache Kafka · Apache Flink (PyFlink) · Streamlit · Docker Compose*
