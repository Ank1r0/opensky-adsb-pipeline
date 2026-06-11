# 5-Minute Slide Script — read fast, hit key points only
# Hard limit 8:00 (going over = fail). Target 5:00 with buffer.
# Each line: [SLIDE n · seconds] then the words to say.

============================================================
TOTAL BUDGET ≈ 4:55.  If you fall behind, rush slides 11–16
(dashboard charts) — say one short line each and move on.
============================================================


[SLIDE 1 · TITLE+DATASET · 25s]
"Hi — this is my OpenSky aircraft-radio project. Aircraft broadcast radio
messages, and ground sensors pick them up. The full day of data is over
20 gigabytes; I worked with samples ranging from 200,000 up to one million
rows. After cleaning, that's about 200,000 rows from 187 sensors and
21,000 aircraft — which I turned into a full end-to-end Big Data pipeline."

[SLIDE 2 · ACCESS · 5s — flip]
"My goal from the start was a real, end-to-end pipeline. I also submitted
OpenSky's access form, so I now have authorised access to their wider
dataset."

[SLIDE 3 · PIPELINE DIAGRAM · 30s]
"This is the full pipeline — it covers the whole range of tasks from the
course. We're short on time today, so I'll keep it high-level; the full
detail will be available once the repository is made public."

[SLIDES 4–6 · CODE (main.py, Spark SQL, Kafka) · 30s TOTAL — flip fast]
4 (main.py): "This is main.py — the orchestrator. Every step is numbered
   and runs in order, so the data flow is easy to follow."
5 (Spark SQL): "Here's the processing engine — Spark, through PySpark, its
   Python API. These are the five analytics queries."
6 (Kafka): "And Kafka for streaming. This version runs at about 100
   messages a second — deliberately small. Real-world streaming is far
   larger; this is a minimal setup that meets the requirement, not a
   production scale."

[SLIDE 7 · ML — FINDING GROUPS (ELBOW) · 15s]
"For the machine learning, I let the model group the messages on its own.
This elbow test selects the number of groups — it pointed to nine."

[SLIDE 8 · ML — CLUSTER RESULT · 15s]
"Here are those nine groups. The quality score, Silhouette, is 0.29 —
modest, but they separate cleanly by signal strength, altitude, and
message type. Note these are not flight phases — they group the sensor
data, not the aircraft behaviour."

[SLIDE 9 · ML — RECOMMENDER · 15s]
"I also built a recommender that suggests the best sensors for each map
region — precision at five is 0.17. The key idea: you cannot recommend a
plane, but you can recommend a sensor — that's why the ML centres on
sensors."

[SLIDE 10 · DASHBOARD OVERVIEW · 20s]
"This is the dashboard, built in Metabase — six business views, each one
drawn from a different stage of the pipeline. Let me go through them
quickly."

[SLIDES 11–16 · SIX CHARTS · 60s TOTAL — ~10s each, one line each]
11 (signal quality): "About three-quarters of messages arrive weak — so
   reception quality is the network's weak point."
12 (signal vs volume): "By sensor type — some are strong but few, others
   carry most of the volume."
13 (cluster centres): "The cluster centres expressed in plain numbers."
14 (streaming windows): "Live traffic, grouped into 30-second windows."
15 (PageRank): "The most-received aircraft — the top one was picked up by
   25 sensors at once."
16 (sensor comparison): "And the bottom line — which receiver hardware
   actually carries the network."

[SLIDE 17 · RESEARCH QUESTIONS — COVERED VS NOT · 35s]
"These are my five original questions, and I'll be honest about each.
Flight paths — partial: I decoded the trajectories, but the sample is only
a few seconds, so on a map it's points, not paths. Region-and-time — partial,
no map. Climbing/cruising/descending — not covered; I used K-Means to satisfy
the clustering task, but it doesn't classify flight phase. Sensor reliability —
covered, that's the real result. Anomalies — partial, just signal quality.
So: one fully covered, the rest simplified or left as a foundation."

[SLIDE 18 · GOAL COVERAGE / HONEST REFLECTION · 35s]
"To be honest about scope: my original goal was reconstructing flight
paths, but the sample spans only a few seconds — on a map it shows as
scattered points, not full paths. So the project deliberately shifted
toward sensor coverage and quality, which I did deliver. The aircraft-side
goals I simplified and left as a prepared foundation. With a dataset this
large and complex, each machine-learning goal is really an epic, not a
single task — so I delivered a small but solid solution and a clean base
for a future team to build on."

[SLIDE 19 · THANK YOU · 5s]
"That's the project — thank you. I'm happy to take any questions."

============================================================
IF TIME IS TIGHT (heading toward 8:00), cut these first:
  - Slide 2 (skip entirely)
  - Slides 13 & 14 (just say "and more dashboard views")
  - Shorten slide 18 to one sentence
============================================================
