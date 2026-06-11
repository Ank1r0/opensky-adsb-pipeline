# Task 13 — 6-Minute Demo (Condensed Deck + Video Plan)

**Project:** Flight Trajectory Reconstruction & Sensor-Network Analytics
**Dataset:** OpenSky Network — Raw Mode S / ADS-B Messages
**Team:** s22734

> Target length: **6 minutes** (≈4 min slides + 2 min live dashboard demo).
> Language is deliberately simple so a non-technical listener follows the whole
> data flow. The four required sections are labelled. The full 14-slide version
> is in `task13_final_demo_slides.md` (backup).

---

## RUNNING ORDER (6:00)

| Time | Slide | Required section |
|------|-------|------------------|
| 0:00–0:45 | 1. Title + Dataset | — |
| 0:45–1:30 | 2. How the Data Flows | §1 Pipeline architecture |
| 1:30–2:15 | 3. What the Machine Learning Found | §2 ML results |
| 2:15–4:15 | 4. Live Dashboard Demo | §3 Visualization dashboard |
| 4:15–5:15 | 5. Business Insights | §4 Business insights |
| 5:15–6:00 | 6. Cloud, Honesty & Close | — |

---

## SLIDE 1 — Title + Dataset  *(0:00–0:45)*

**On slide:**
- Flight Trajectory Reconstruction & Sensor-Network Analytics
- **OpenSky Network** — open-source community sensors scanning aircraft in **real time**
- Used **one openly available day**; full historical access requires a justified request (ticket) to OpenSky
- 300,000 raw messages → **621,440 clean rows** · 211 sensors · ~57,000 aircraft
- Team s22734

**Say:**
> "Every aircraft constantly broadcasts a little radio message — where it is, how fast, how high. The OpenSky Network is an open-source project: a community of ground sensors that scan these aircraft signals in real time and share the data publicly. One single day of that live tracking is free to any anonymous user — that's what I used. To pick any specific time window from their larger archive you have to submit a request through their form, with an explanation and your personal details, so I simply continued with the free one-day sample. From that day I took three hundred thousand raw messages and cleaned them into about six hundred thousand usable rows, from two hundred eleven sensors and roughly fifty-seven thousand aircraft. My project turns that raw radio into business insight."

---

## SLIDE 2 — How the Data Flows  *(0:45–1:30)*  · **§1 PIPELINE ARCHITECTURE**

**On slide (simple diagram):**
```
Raw radio → Clean → Analyse → Machine Learning → Live stream → Network graph → Dashboard
```
- Eight stages, **one command**: `python main.py`
- Built with PySpark, scikit-learn, Kafka, Metabase
- Every stage saves its results; fully reproducible

**Say:**
> "Here's the whole journey in one line. Raw radio comes in, gets cleaned, analysed, fed through machine learning, replayed as a live stream, turned into a network graph, and finally shown on a dashboard. The important part: this entire pipeline runs from a single command. Press run, and twelve stages execute in order and save their results. Anyone can reproduce it."

---

## SLIDE 3 — What the Machine Learning Found  *(1:30–2:15)*  · **§2 ML RESULTS**

**On slide:**
- Each row is really **sensor data** — the aircraft information is **encoded inside a hex payload** that must be decoded:
  ```
  rawMessage: a00006b0200464b8c381606f98da
     decodes → DF 20 · ICAO 398561 · Altitude 9,800 ft
  ```
- **Grouping (clustering):** 3 natural message profiles — Silhouette **0.21**
- **Recommending:** best sensor per map region — **Precision@5 = 0.18**
- Why sensors, not aircraft: you cannot recommend a plane (transient), but you *can* recommend a **sensor** (stable, repeatable)

**Say:**
> "Here's a nuance that shaped the whole project. Every row is, at heart, sensor data — one sensor catching one signal — and the aircraft details are locked inside an encoded hex payload, like this one, that I have to decode into things like downlink format, aircraft ID, and altitude. Because of that, the machine learning naturally centres on the sensors. I grouped the messages into three natural profiles, and I built a recommender — but notice it recommends *sensors*, not planes. You can't recommend a plane: there are fifty-seven thousand of them and each appears for only seconds. A sensor is stable and repeatable, so it's the right thing to recommend — which sensor best covers a given area. That's why the core of the analysis is sensor-focused. About one in six of the recommender's top picks is a direct hit, which is strong for data this sparse."

---

## SLIDE 4 — Live Dashboard Demo  *(2:15–4:15)*  · **§3 VISUALIZATION DASHBOARD**

**On slide (static fallback = `dashboard_overview.png`):**
- Metabase dashboard · 6 panels · built from every stage's output
- *(switch to the live browser here)*

**Say (intro, then switch to the live demo — see Video Plan below):**
> "Now the dashboard itself — this is where everything comes together for a non-technical viewer. Let me switch to it live."

*(Run the 2-minute demo, then return.)*

---

## SLIDE 5 — Business Insights  *(4:15–5:15)*  · **§4 BUSINESS INSIGHTS**

**On slide:**
1. **Load is concentrated** — one sensor hears 6,390 aircraft (~21× average); 75% of signal is weak
   → *protect the top-10 sensors with monitoring & backup*
2. **Smallest group = anomalies** — Cluster 2 has the weakest live signal (19 vs 72)
   → *send those events to an alert channel*
3. **One core, 31 loners** — 128 of 211 sensors form one community; 31 isolated
   → *review the 31: drop the dead ones, promote the useful edge sensors*

**Say:**
> "Three takeaways a manager could act on tomorrow. One: the network leans on just a few sensors — one of them hears twenty-one times more aircraft than average — so those are the ones to protect with monitoring and backup. Two: the smallest message group lines up with the weakest live signal, so it's the perfect trigger for an automatic anomaly alert. Three: the network is really one big cluster of sensors plus thirty-one loners — those thirty-one are either dead weight to retire, or valuable edge coverage to promote. Every one of these is tied to a real number from the project."

---

## SLIDE 6 — Cloud, Honesty & Close  *(5:15–6:00)*

**On slide:**
- **Cloud:** Azure Blob Storage (still live) for the data; compute moved **local**
- Budget €100 → Polish region cheap, but **student plan blocked Databricks** → forced to Sweden at **€2/day** just to rent
- GCP backup (~5,000 zł training credits) kept in reserve; not migrated — time over money
- **Honest scope:** delivered as many of the original goals as possible; built a **foundation others can take further**
- **As FinOps I failed; as a Data Engineer I kept contributing.** Thank you — questions?

**Say:**
> "Two honest notes to close. On the cloud: I had Azure experience, so I stored the data in Azure Blob Storage — it's still running today. I had a hundred euros of credit. The Polish region was cheap, but when I went to set up the processing tools, the student plan didn't give access to Databricks, so I had to switch to the Sweden region, where I was paying two euros a day just to keep a server rented. I also had a GCP backup with around five thousand zloty of training credits. After weighing it up, I decided not to migrate finished work — that costs more time than money — and instead worked locally and covered as many of my original goals as I could. So, honestly: as a FinOps practitioner I failed — I didn't plan the credits and tools well enough, and that's exactly a FinOps responsibility. But as a Data Engineer I kept contributing and following the goals, and even where I didn't fully solve them, I left a clean foundation that a future team could easily pick up. Thank you — I'm happy to take questions."

---

# VIDEO / LIVE DEMO PLAN (2:00)

**Goal:** show the dashboard telling the full story, in plain language, in two minutes.
**Prep before recording:**
- `docker compose up -d metabase` running; dashboard open at `http://localhost:3000`
- All 6 charts already loaded on one dashboard page (no waiting on screen)
- Browser zoom set so all panels are readable in the recording
- Have `data_examples/dashboard/screenshots/dashboard_overview.png` open in a tab as fallback

**Recording shot list:**

| Time | Action on screen | Say |
|------|------------------|-----|
| 0:00–0:15 | Full dashboard in view, slow scroll top-to-bottom | "This is the whole project on one screen — six views, each built from a different stage of the pipeline." |
| 0:15–0:35 | Hover the **signal-quality donut** | "Start here: three-quarters of all messages arrive as weak signal. That already tells us coverage is the network's weak point." |
| 0:35–0:55 | Point to **signal-vs-volume bars** | "This compares the receiver types. dump1090 units are loud but few; OpenSky units are the workhorse carrying most of the volume." |
| 0:55–1:15 | Point to **cluster table**, then **streaming bars** | "These are the three flight profiles the model found — and next to it, the same data flowing live in thirty-second buckets." |
| 1:15–1:35 | Point to **PageRank bar chart** | "Here are the most-watched aircraft. The top one was picked up by thirty-eight different sensors at once." |
| 1:35–1:50 | Point to **sensor-type comparison combo** | "And the bottom line for a manager: which hardware actually carries the network — dump1090 handles over a hundred thousand messages." |
| 1:50–2:00 | Click one bar → "See underlying records" | "Every chart is interactive — one click drills into the raw rows behind it." |

**Fallback if Metabase misbehaves on the day:** narrate the same script over `dashboard_overview.png`. The story is identical; only the interactivity click is lost.
