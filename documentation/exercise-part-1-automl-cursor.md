# Exercise Part 1 (3 points): Rapid ML Prototype with AutoML + Cursor AI (NO self-testing)

**Course:** Analysis of Large Data Sets (ADD)  
**Week:** 7 — Machine Learning on Big Data  
**Time limit:** 25–30 minutes (in-class)  
**Points:** **3**

---

## Goal

Build a **working, runnable AutoML modelling prototype** with Cursor AI assistance — *without* asking the agent to write tests or self-verify.

---

## Mandatory workflow rule: dedicated branch + link submission

You must solve this part on a **dedicated branch** in your repository.

- Branch name suggestion: `exercise/week7-part1-automl`
- Your submission must be a **link to the branch** (GitHub URL).

If you submit a link to `main` (or no branch), this part is **not graded**.

---

## Mandatory evidence: full Cursor AI chat history (required to pass)

You must include a **full transcript of your Cursor AI chats** used for this exercise.

- Put it in `documentation/cursor_chat_part1.md`
- Copy/paste the full conversation(s) you had with Cursor AI (do not summarise).

**Without the full chat history file, this part is an automatic fail (0 points).**

---

## Setup (5–7 min)

### Install Cursor AI

1. Download Cursor: [Cursor](https://www.cursor.com/)
2. Install it and sign in.
3. Open your project folder in Cursor.

### Pick ONE AutoML option

Choose one that you can install quickly:

- **FLAML**: `pip install flaml`
- **PyCaret**: `pip install pycaret`
- **H2O AutoML**: `pip install h2o` (requires Java; only pick if you already have it)

---

## Dataset rules

Use either:

- your course project dataset, or
- a public dataset (CSV/Parquet) that you can load fast.

Constraints:

- supervised problem (**classification or regression**),
- fits in memory,
- include a **small sample** in `data_examples/` or provide a stable download script.

---

## What to build (deliverables)

Your branch must contain:

- `scripts/train_automl.py` (or a notebook) that runs end-to-end:
  - load data
  - split train/valid (or train/test)
  - run AutoML (with a strict time budget)
  - save outputs
- `documentation/automl_prototype_report_part1.md`
- `documentation/cursor_chat_part1.md` (**mandatory**)
- `data_examples/`
  - dataset sample OR download script
  - `predictions_sample.csv` (or equivalent)
  - `leaderboard.csv` (or equivalent)

---

## How to use Cursor AI (prompt guidance — no ready-made prompts)

Do not ask for “a perfect model”. Ask for a **runnable prototype**.

Your prompt must include these elements:

- **Goal**: runnable AutoML training pipeline (classification/regression)
- **Constraints**: time budget, random seed, clear repo structure
- **Dataset contract**: path/source + target column
- **Evaluation protocol**: split method + metric choice
- **Outputs**: predictions sample + leaderboard + console summary
- **How to run**: exact command + dependencies

Important constraints for Part 1:

- Do **not** ask the agent to write tests
- Do **not** ask the agent to run tests or self-verify

---

## Scoring (3 points)

- **1.5 pts**: pipeline runs end-to-end and produces outputs
- **0.5 pts**: evaluation protocol is reasonable and documented (split + metric)
- **0.5 pts**: outputs saved and paths documented (`data_examples/`)
- **0.5 pts**: report is clear + contains “How to run”

**Hard requirement:** `documentation/cursor_chat_part1.md` exists and contains full chat history.

