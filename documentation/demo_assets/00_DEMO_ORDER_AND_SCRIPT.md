# Demo — Click Order & Simple Script

Just open the files in this folder **top to bottom** (they are numbered).
For each one, the simple words to say are below. Files named `SHOW_CODE_*.txt`
mean: open that code file in your editor and scroll for ~5 seconds.

Total target: ~6 minutes (≈2 minutes on the dashboard).

---

## SECTION 1 — Pipeline Architecture  *(~1 min)*

**`01_Pipeline_Architecture.png`**
> "This is the whole project. Aircraft send radio messages, ground sensors catch
> them, and my pipeline takes that raw radio and turns it into clean data,
> machine learning, a live stream, a network graph, and finally a dashboard.
> Eight stages — and it all runs from one command."

**`02_SHOW_CODE_main.py.txt`**  → open `main.py`, scroll the 12 steps
> "Here is that one command — twelve stages, top to bottom."

**`03_SHOW_CODE_sql_pipeline.py.txt`**  → open `scripts/data_processing/sql_pipeline.py`
> "Real Spark SQL — five queries analysing the sensor network."

**`04_SHOW_CODE_producer.py.txt`**  → open `scripts/streaming/producer.py`
> "And the Kafka producer that replays the data as a live stream."

---

## SECTION 2 — Machine Learning Results  *(~1 min)*

Say this first (the simple explanation of what the ML is):
> "A quick note on the data: every row is really *sensor* data — one sensor
> catching one signal — and the aircraft details are hidden inside an encoded
> code that I decode. That matters, because you can't recommend a plane —
> there are 57,000 of them and each is seen for only seconds. But you *can*
> recommend a sensor. So the machine learning focuses on the sensors."

**`05_ML_Image_1_elbow_curve.png`**
> "First, grouping. This 'elbow' test told me the messages fall into three
> natural groups."

**`06_ML_Image_2_clusters.png`**
> "Here are those three groups — think of them as three flight profiles, like
> cruising versus climbing. The quality score is 0.21, which is modest but the
> groups are clearly separated and meaningful."

**`07_ML_Image_3_recommendations.png`**
> "Second, recommending. For each map region, the model suggests the best
> sensors to cover it. About one in six of its top picks is a direct hit —
> strong for data this thin."

---

## SECTION 3 — Visualization Dashboard  *(~2 min)*

**Best option: switch to the live Metabase dashboard** at http://localhost:3000.
If anything breaks, click the images below instead — same story.

**`08_Dashboard_Overview.png`** (shows all 6 at once)
> "This is the business dashboard — six views, each built from a different stage."

Then walk the six (live, or via images 09–14), ~15 seconds each:

- **`09_Visualisation_Chart_1_signal_quality.png`** — "Three-quarters of all messages arrive as weak signal — coverage is the weak point."
- **`10_Visualisation_Chart_2_signal_vs_volume.png`** — "Compares the receiver types: some are loud but few, others carry the volume."
- **`11_Visualisation_Chart_3_clusters.png`** — "The three flight profiles in plain numbers."
- **`12_Visualisation_Chart_4_streaming.png`** — "Live traffic in 30-second buckets."
- **`13_Visualisation_Chart_5_pagerank.png`** — "The most-watched aircraft — one was seen by 38 sensors at once."
- **`14_Visualisation_Chart_6_sensor_types.png`** — "The bottom line: which hardware carries the network."

> Close with: "And every chart is clickable — one click drills into the raw rows."

---

## SECTION 4 — Business Insights  *(~1 min, just speak)*

Say three things — each is a number, then what to do about it:

1. > "The network leans on a few sensors — one hears 6,390 aircraft, about 21
>    times the average, and most signal is weak. So: **protect the top sensors
>    with monitoring and backup.**"

2. > "The smallest group of messages lines up with the weakest live signal. So:
>    **turn that group into an automatic alert** for problems."

3. > "128 of 211 sensors form one big cluster, and 31 sit alone. So: **review
>    those 31 — drop the useless ones, keep the ones giving edge coverage.**"

---

## CLOSE  *(~45 sec) — the goals, in simple words*

> "About my goals — I started wanting to answer five questions about the
> aircraft and the sensors. I fully answered three: I rebuilt flight paths,
> I grouped the flights into profiles, and I measured how reliable the sensor
> network is. Two — a live map and a flight-phase labeller — I didn't finish,
> partly time and partly because the data pulled me toward the sensor side.
>
> Honestly: on managing the cloud budget I failed — I burned money faster than
> I planned. But as an engineer I never stopped building, and I left a clean,
> simple project that someone else could easily pick up and take further.
> Thank you — questions?"

---

### Pre-recording checklist
- [ ] Metabase running (`docker compose up -d metabase`), dashboard open in a browser tab
- [ ] Editor open with `main.py`, `sql_pipeline.py`, `producer.py` in tabs
- [ ] This folder open in a window so you can click images 01 → 14 in order
- [ ] The slide deck (`s22734_final_demo.pptx`) open as the backing visual
