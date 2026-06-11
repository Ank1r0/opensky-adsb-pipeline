"""
build_deck.py — generates the Task 13 6-minute demo deck (.pptx)

Theme: radar / aviation — deep navy background, teal/cyan accent, amber highlight.
Run:  python documentation/presentation/build_deck.py
Output: documentation/presentation/s22734_final_demo.pptx
"""

from pathlib import Path
from pptx import Presentation
from pptx.util import Inches, Pt, Emu
from pptx.dml.color import RGBColor
from pptx.enum.text import PP_ALIGN, MSO_ANCHOR
from pptx.enum.shapes import MSO_SHAPE
from PIL import Image

ROOT = Path(__file__).resolve().parents[2]
OUT  = Path(__file__).resolve().parent / "s22734_final_demo.pptx"
DASH_IMG  = ROOT / "data_examples" / "dashboard" / "screenshots" / "dashboard_overview.png"
GRAPH_IMG = ROOT / "data_examples" / "graph_mining" / "graph_visualisation.png"

# ── Palette ─────────────────────────────────────────────────────────────────
NAVY   = RGBColor(0x0A, 0x1A, 0x2F)   # background
PANEL  = RGBColor(0x14, 0x2A, 0x44)   # card panel
PANEL2 = RGBColor(0x1B, 0x35, 0x52)   # lighter panel
TEAL   = RGBColor(0x2D, 0xD4, 0xBF)   # primary accent
CYAN   = RGBColor(0x38, 0xBD, 0xF8)   # secondary accent
AMBER  = RGBColor(0xF5, 0xA6, 0x23)   # highlight
LIGHT  = RGBColor(0xE8, 0xF0, 0xF7)   # main text
MUTED  = RGBColor(0x8A, 0xA0, 0xB6)   # muted text
WHITE  = RGBColor(0xFF, 0xFF, 0xFF)

HEAD_FONT = "Trebuchet MS"
BODY_FONT = "Calibri"
MONO_FONT = "Consolas"

EMU_W, EMU_H = Inches(13.333), Inches(7.5)


def new_prs():
    prs = Presentation()
    prs.slide_width = EMU_W
    prs.slide_height = EMU_H
    return prs


def blank(prs):
    s = prs.slides.add_slide(prs.slide_layouts[6])
    bg = s.background.fill
    bg.solid()
    bg.fore_color.rgb = NAVY
    return s


def rect(slide, x, y, w, h, color, line=None, line_w=None):
    sp = slide.shapes.add_shape(MSO_SHAPE.RECTANGLE, Inches(x), Inches(y), Inches(w), Inches(h))
    sp.fill.solid()
    sp.fill.fore_color.rgb = color
    if line is None:
        sp.line.fill.background()
    else:
        sp.line.color.rgb = line
        sp.line.width = Pt(line_w or 1)
    sp.shadow.inherit = False
    return sp


def rrect(slide, x, y, w, h, color, line=None, line_w=None):
    sp = slide.shapes.add_shape(MSO_SHAPE.ROUNDED_RECTANGLE, Inches(x), Inches(y), Inches(w), Inches(h))
    sp.fill.solid()
    sp.fill.fore_color.rgb = color
    if line is None:
        sp.line.fill.background()
    else:
        sp.line.color.rgb = line
        sp.line.width = Pt(line_w or 1)
    sp.shadow.inherit = False
    return sp


def text(slide, x, y, w, h, runs, align=PP_ALIGN.LEFT, anchor=MSO_ANCHOR.TOP,
         space_after=None, line_spacing=None):
    """runs = list of (string, size, color, bold, font, italic)"""
    tb = slide.shapes.add_textbox(Inches(x), Inches(y), Inches(w), Inches(h))
    tf = tb.text_frame
    tf.word_wrap = True
    tf.vertical_anchor = anchor
    tf.margin_left = 0
    tf.margin_right = 0
    tf.margin_top = 0
    tf.margin_bottom = 0
    first = True
    for line in runs:
        p = tf.paragraphs[0] if first else tf.add_paragraph()
        first = False
        p.alignment = align
        if space_after is not None:
            p.space_after = Pt(space_after)
        if line_spacing is not None:
            p.line_spacing = line_spacing
        for (txt, size, color, bold, font, italic) in line:
            r = p.add_run()
            r.text = txt
            r.font.size = Pt(size)
            r.font.color.rgb = color
            r.font.bold = bold
            r.font.italic = italic
            r.font.name = font
    return tb


def R(txt, size, color, bold=False, font=BODY_FONT, italic=False):
    return (txt, size, color, bold, font, italic)


def section_tag(slide, label):
    """Small teal accent bar + uppercase section label, top-left."""
    rect(slide, 0.6, 0.55, 0.09, 0.55, TEAL)
    text(slide, 0.82, 0.5, 11, 0.7,
         [[R(label, 13, TEAL, True, HEAD_FONT)]], anchor=MSO_ANCHOR.MIDDLE)


def title(slide, x, y, w, txt, size=32):
    text(slide, x, y, w, 1.0, [[R(txt, size, LIGHT, True, HEAD_FONT)]],
         anchor=MSO_ANCHOR.MIDDLE)


# ════════════════════════════════════════════════════════════════════════════
prs = new_prs()

# ── SLIDE 1 — Title + Dataset ───────────────────────────────────────────────
s = blank(prs)
# accent strip down the left
rect(s, 0, 0, 0.18, 7.5, TEAL)
text(s, 0.7, 1.05, 12, 0.5, [[R("ADS-B  ·  END-TO-END BIG DATA PROJECT", 14, TEAL, True, HEAD_FONT)]])
text(s, 0.7, 1.55, 12, 1.6,
     [[R("Flight Trajectory Reconstruction", 40, LIGHT, True, HEAD_FONT)],
      [R("& Sensor-Network Analytics", 40, LIGHT, True, HEAD_FONT)]],
     line_spacing=1.0)
text(s, 0.7, 3.25, 12, 0.5,
     [[R("OpenSky Network — open-source sensors scanning aircraft in real time", 16, MUTED, False, BODY_FONT)]])

# stat callouts
stats = [("300K", "raw messages"), ("621K", "clean rows"), ("211", "ground sensors"), ("~57K", "aircraft")]
sx = 0.7
for big, small in stats:
    rrect(s, sx, 4.2, 2.7, 1.35, PANEL)
    text(s, sx, 4.35, 2.7, 0.8, [[R(big, 34, TEAL, True, HEAD_FONT)]], align=PP_ALIGN.CENTER, anchor=MSO_ANCHOR.MIDDLE)
    text(s, sx, 5.05, 2.7, 0.4, [[R(small, 13, MUTED, False, BODY_FONT)]], align=PP_ALIGN.CENTER)
    sx += 2.95
text(s, 0.7, 6.35, 12, 0.6,
     [[R("Free 1-day public sample · full archive needs a justified request to OpenSky", 13, MUTED, False, BODY_FONT, True)]])
text(s, 0.7, 6.85, 12, 0.4, [[R("Team s22734  ·  Analysis of Large Data Sets (ADD)", 12, MUTED, False, BODY_FONT)]])

# ── SLIDE 2 — How the Data Flows (Pipeline) ─────────────────────────────────
s = blank(prs)
section_tag(s, "1 · DATA PIPELINE ARCHITECTURE")
title(s, 0.6, 1.25, 12, "How the Data Flows")
text(s, 0.62, 2.05, 12, 0.5, [[R("Eight stages — one command:  ", 16, MUTED, False, BODY_FONT),
                               R("python main.py", 16, AMBER, True, MONO_FONT)]])

stages = ["Raw\nradio", "Clean", "Analyse", "Machine\nLearning", "Live\nstream", "Network\ngraph", "Dashboard"]
n = len(stages)
chip_w, gap = 1.55, 0.18
total = n * chip_w + (n - 1) * gap
x0 = (13.333 - total) / 2
y0 = 3.1
for i, st in enumerate(stages):
    cx = x0 + i * (chip_w + gap)
    accent = TEAL if i in (0, 6) else CYAN
    rrect(s, cx, y0, chip_w, 1.25, PANEL2)
    rect(s, cx, y0, chip_w, 0.09, accent)
    lines = st.split("\n")
    runs = [[R(l, 14, LIGHT, True, HEAD_FONT)] for l in lines]
    text(s, cx, y0 + 0.2, chip_w, 1.0, runs, align=PP_ALIGN.CENTER, anchor=MSO_ANCHOR.MIDDLE, line_spacing=1.0)
    if i < n - 1:
        text(s, cx + chip_w - 0.02, y0, gap + 0.04, 1.25,
             [[R("›", 22, TEAL, True, HEAD_FONT)]], align=PP_ALIGN.CENTER, anchor=MSO_ANCHOR.MIDDLE)

# bottom strip — tools + reproducible
rrect(s, x0, 5.05, total, 1.4, PANEL)
text(s, x0 + 0.4, 5.25, total - 0.8, 0.5,
     [[R("Built with  ", 15, MUTED, False, BODY_FONT),
       R("PySpark · scikit-learn · Kafka · Metabase", 15, LIGHT, True, BODY_FONT)]])
text(s, x0 + 0.4, 5.75, total - 0.8, 0.6,
     [[R("Raw radio comes in, gets cleaned, analysed, learned from, streamed, "
         "turned into a network graph, and shown on a dashboard — every stage saves "
         "its results and is fully reproducible.", 13.5, MUTED, False, BODY_FONT)]])

# ── SLIDE 3 — ML Results ────────────────────────────────────────────────────
s = blank(prs)
section_tag(s, "2 · MACHINE LEARNING RESULTS")
title(s, 0.6, 1.25, 12, "What the Machine Learning Found")

# left: the encoded-row example
rrect(s, 0.6, 2.25, 6.0, 2.3, PANEL)
text(s, 0.85, 2.45, 5.6, 0.4, [[R("Each row is really SENSOR data —", 14, LIGHT, True, BODY_FONT)]])
text(s, 0.85, 2.85, 5.6, 0.4, [[R("aircraft info is encoded in a hex payload:", 14, MUTED, False, BODY_FONT)]])
rrect(s, 0.85, 3.35, 5.5, 0.6, NAVY)
text(s, 0.95, 3.42, 5.3, 0.45, [[R("a00006b0200464b8c381606f98da", 14, TEAL, True, MONO_FONT)]], anchor=MSO_ANCHOR.MIDDLE)
text(s, 0.85, 4.05, 5.6, 0.45,
     [[R("decodes -> ", 13, MUTED, False, BODY_FONT),
       R("DF 20 · ICAO 398561 · Altitude 9,800 ft", 13, LIGHT, True, MONO_FONT)]])

# right: two ML stat cards
rrect(s, 6.9, 2.25, 2.95, 2.3, PANEL2)
text(s, 6.9, 2.5, 2.95, 0.5, [[R("Clustering", 15, CYAN, True, HEAD_FONT)]], align=PP_ALIGN.CENTER)
text(s, 6.9, 2.95, 2.95, 0.8, [[R("3", 44, TEAL, True, HEAD_FONT)]], align=PP_ALIGN.CENTER, anchor=MSO_ANCHOR.MIDDLE)
text(s, 6.9, 3.75, 2.95, 0.4, [[R("flight profiles", 13, MUTED, False, BODY_FONT)]], align=PP_ALIGN.CENTER)
text(s, 6.9, 4.1, 2.95, 0.4, [[R("Silhouette 0.21", 13, LIGHT, True, BODY_FONT)]], align=PP_ALIGN.CENTER)

rrect(s, 10.05, 2.25, 2.95, 2.3, PANEL2)
text(s, 10.05, 2.5, 2.95, 0.5, [[R("Recommender", 15, CYAN, True, HEAD_FONT)]], align=PP_ALIGN.CENTER)
text(s, 10.05, 2.95, 2.95, 0.8, [[R("0.18", 40, TEAL, True, HEAD_FONT)]], align=PP_ALIGN.CENTER, anchor=MSO_ANCHOR.MIDDLE)
text(s, 10.05, 3.75, 2.95, 0.4, [[R("Precision@5", 13, MUTED, False, BODY_FONT)]], align=PP_ALIGN.CENTER)
text(s, 10.05, 4.1, 2.95, 0.4, [[R("best sensor / region", 13, LIGHT, True, BODY_FONT)]], align=PP_ALIGN.CENTER)

# bottom takeaway
rect(s, 0.6, 5.05, 0.09, 1.4, AMBER)
text(s, 0.85, 5.05, 12.0, 1.5,
     [[R("Why sensors, not planes:", 16, AMBER, True, HEAD_FONT)],
      [R("You cannot recommend a plane — 57,000 of them, each seen for seconds. "
         "A sensor is stable and repeatable, so it is the right thing to model and "
         "recommend. That is why the analysis centres on the sensor network.", 14.5, LIGHT, False, BODY_FONT)]],
     space_after=4)

# ── SLIDE 4 — Live Dashboard Demo ───────────────────────────────────────────
s = blank(prs)
section_tag(s, "3 · VISUALIZATION DASHBOARD")
title(s, 0.6, 1.25, 6.2, "Live Dashboard Demo")
text(s, 0.62, 2.15, 5.9, 2.6,
     [[R("Metabase", 18, CYAN, True, HEAD_FONT)],
      [R("6 panels, built from every stage of the pipeline, "
         "reading a SQLite database.", 14.5, LIGHT, False, BODY_FONT)],
      [R("", 6, LIGHT, False, BODY_FONT)],
      [R("Signal quality · sensor volume · clusters · "
         "streaming windows · PageRank · sensor comparison.", 14, MUTED, False, BODY_FONT)]],
     space_after=8)
rect(s, 0.62, 5.15, 0.09, 1.1, AMBER)
text(s, 0.85, 5.15, 5.6, 1.2,
     [[R("LIVE NOW", 14, AMBER, True, HEAD_FONT)],
      [R("Switching to the browser — every chart is interactive and "
         "drills into the raw rows.", 13.5, LIGHT, False, BODY_FONT)]], space_after=3)

# dashboard image on the right
if DASH_IMG.exists():
    iw, ih = Image.open(DASH_IMG).size
    max_h = 5.1
    w = max_h * (iw / ih)
    if w > 6.2:
        w = 6.2
        max_h = w * (ih / iw)
    img_x = 6.95
    img_y = 1.3
    rrect(s, img_x - 0.12, img_y - 0.12, w + 0.24, max_h + 0.24, PANEL2)
    s.shapes.add_picture(str(DASH_IMG), Inches(img_x), Inches(img_y), Inches(w), Inches(max_h))

# ── SLIDE 5 — Business Insights ─────────────────────────────────────────────
s = blank(prs)
section_tag(s, "4 · BUSINESS INSIGHTS")
title(s, 0.6, 1.25, 12, "Three Actionable Insights")

cards = [
    ("6,390", "aircraft heard by the top sensor (~21x average); 75% of signal is weak",
     "Protect the top-10 sensors with monitoring & backup."),
    ("19 vs 72", "Cluster 2 shows the weakest live signal (dBm) versus its centroid",
     "Route Cluster 2 events to an automatic anomaly alert."),
    ("128 / 211", "sensors form one core community; 31 are isolated outliers",
     "Review the 31: retire dead ones, promote edge coverage."),
]
cw, cgap = 3.95, 0.25
cx = 0.7
for big, desc, action in cards:
    rrect(s, cx, 2.25, cw, 4.0, PANEL)
    rect(s, cx, 2.25, cw, 0.12, TEAL)
    text(s, cx + 0.3, 2.55, cw - 0.6, 0.9, [[R(big, 32, TEAL, True, HEAD_FONT)]], anchor=MSO_ANCHOR.MIDDLE)
    text(s, cx + 0.3, 3.5, cw - 0.6, 1.55, [[R(desc, 15, LIGHT, False, BODY_FONT)]],
         anchor=MSO_ANCHOR.MIDDLE, line_spacing=1.1)
    rect(s, cx + 0.3, 5.15, cw - 0.6, 0.02, PANEL2)
    text(s, cx + 0.3, 5.3, cw - 0.6, 0.9,
         [[R("→ ", 14, AMBER, True, BODY_FONT), R(action, 14, AMBER, True, BODY_FONT)]])
    cx += cw + cgap

# ── SLIDE 6 — Cloud + Close ─────────────────────────────────────────────────
s = blank(prs)
rect(s, 0, 0, 0.18, 7.5, AMBER)
text(s, 0.7, 0.7, 12, 0.5, [[R("CLOUD JOURNEY · HONEST CLOSE", 14, AMBER, True, HEAD_FONT)]])
title(s, 0.7, 1.2, 12, "From Cloud to Local — a FinOps Lesson", 30)

bullets = [
    ("Azure Blob Storage", " holds the data — still live today; compute moved local."),
    ("€100 budget", " — Polish region was cheap, but the student plan blocked Databricks."),
    ("Forced to Sweden", " at ~€2/day just to rent; one active day burned 8% of the budget."),
    ("GCP backup (~5,000 zł)", " kept in reserve — migrating finished work costs more time than money."),
]
by = 2.2
for head, rest in bullets:
    rrect(s, 0.7, by, 0.16, 0.16, TEAL)
    text(s, 1.05, by - 0.12, 11.5, 0.5,
         [[R(head, 15, LIGHT, True, BODY_FONT), R(rest, 15, MUTED, False, BODY_FONT)]])
    by += 0.62

# closing line
rrect(s, 0.7, 5.0, 11.9, 1.15, PANEL)
text(s, 0.7, 5.0, 11.9, 1.15,
     [[R("As a FinOps practitioner I failed — but as a Data Engineer I kept building.",
         19, TEAL, True, HEAD_FONT)]],
     align=PP_ALIGN.CENTER, anchor=MSO_ANCHOR.MIDDLE)
text(s, 0.7, 6.35, 11.9, 0.6,
     [[R("3 of 5 goals delivered · a clean, reproducible foundation others can extend.   ",
         14, MUTED, False, BODY_FONT, True),
       R("Thank you — questions?", 14, AMBER, True, BODY_FONT)]],
     align=PP_ALIGN.CENTER)

prs.save(str(OUT))
print(f"Saved: {OUT}")
print(f"Slides: {len(prs.slides._sldIdLst)}")
