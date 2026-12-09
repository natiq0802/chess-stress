"""Draw the presentation charts from the CSV results of the Spark analytics.

usage: python3 charts.py <results dir> <output dir>
The results dir holds one CSV per result table (copied from HDFS lichess/results).
"""
import csv
import sys
from collections import defaultdict
from pathlib import Path

import matplotlib
matplotlib.use("Agg")
import matplotlib.pyplot as plt

RES, OUT = Path(sys.argv[1]), Path(sys.argv[2])
OUT.mkdir(parents=True, exist_ok=True)

# palette: reference categorical slots 1-2, deck ink and paper
BLUE, ORANGE, GRAY = "#257de0", "#f47230", "#8A94A6"
INK, SOFT, PAPER, GRID = "#14213D", "#4A5568", "#FBFBF8", "#DDE2E8"
FONT = "Arial"
# STYLE=nyu: NYU purple in place of blue, white background, serif font (for the NYU-style slides)
import os
if os.environ.get("STYLE") == "nyu":
    BLUE, INK, PAPER, FONT = "#57068C", "#1A1A1A", "#FFFFFF", "Times New Roman"

plt.rcParams.update({
    "font.family": FONT, "font.size": 18, "text.color": INK,
    "axes.edgecolor": GRID, "axes.labelcolor": SOFT, "axes.titlesize": 20,
    "xtick.color": SOFT, "ytick.color": SOFT, "axes.grid": True, "grid.color": GRID,
    "grid.linewidth": 0.8, "axes.spines.top": False, "axes.spines.right": False,
    "figure.facecolor": PAPER, "axes.facecolor": PAPER, "legend.frameon": False,
})


def rows(name):
    with open(RES / f"{name}.csv") as f:
        return list(csv.DictReader(f))


def save(fig, name):
    fig.tight_layout()
    fig.savefig(OUT / f"{name}.png", dpi=200)
    plt.close(fig)
    print("wrote", OUT / f"{name}.png")


def streak_order(s):
    return int(s.rstrip("+"))


# 1. calibration of the Elo formula (all speeds pooled, weighted by games)
acc = defaultdict(lambda: [0, 0.0, 0.0])
for r in rows("mm_calibration"):
    a = acc[float(r["expBin"])]
    n = int(r["games"])
    a[0] += n
    a[1] += n * float(r["meanExpected"])
    a[2] += n * float(r["meanActual"])
bins = sorted(acc)
exp = [acc[b][1] / acc[b][0] for b in bins]
act = [acc[b][2] / acc[b][0] for b in bins]
fig, ax = plt.subplots(figsize=(10, 6.2))
ax.plot([0, 1], [0, 1], color=GRAY, linewidth=2, linestyle="--")
ax.plot(exp, act, color=BLUE, linewidth=2.5, marker="o", markersize=8)
ax.annotate("perfect prediction", (0.8, 0.8), xytext=(0.84, 0.70), color=SOFT, fontsize=18,
            arrowprops=dict(arrowstyle="-", color=GRAY))
ax.annotate("actual white score", (exp[2], act[2]), xytext=(0.03, 0.55), color=BLUE, fontsize=18,
            fontweight="bold", arrowprops=dict(arrowstyle="-", color=BLUE))
ax.set_xlabel("white’s expected score from the Elo formula")
ax.set_ylabel("white’s actual score")
ax.set_xlim(0, 1)
ax.set_ylim(0, 1)
save(fig, "calibration")

# 2. tilt: performance vs the streak brought into the game
def streak_series(name):
    rs = sorted(rows(name), key=lambda r: streak_order(r["streak"]))
    return ([r["streak"] for r in rs], [float(r["meanResidual"]) * 100 for r in rs],
            [1.96 * float(r["stdErr"]) * 100 for r in rs], [float(r["eloResidual"]) * 100 for r in rs],
            [int(r["games"]) for r in rs])

lx, ly, le, lelo, ln = streak_series("tilt_loss_streak")
wx, wy, we, _, _ = streak_series("tilt_win_streak")
fig, ax = plt.subplots(figsize=(10, 6.2))
ax.axhline(0, color=INK, linewidth=1)
pos = range(len(lx))
ax.errorbar([p - 0.06 for p in pos], ly, yerr=le, color=ORANGE, linewidth=2.5, marker="o", markersize=8,
            capsize=4, label="after N losses in a row")
ax.errorbar([p + 0.06 for p in pos], wy, yerr=we, color=BLUE, linewidth=2.5, marker="o", markersize=8,
            capsize=4, label="after N wins in a row")
ax.plot(list(pos), lelo, color=GRAY, linewidth=2, linestyle="--", marker="o", markersize=6,
        label="after N losses, naive Elo baseline")
ax.set_xticks(list(pos))
ax.set_xticklabels(lx)
ax.set_xlabel("streak length N (same session, same speed)")
ax.set_ylabel("score vs expectation (percentage points)")
ax.legend(loc="lower left", fontsize=17)
save(fig, "tilt")

# 2b. tilt by speed: performance after 4+ losses in a row
spd = {r["speed"]: r for r in rows("tilt_loss_streak_speed") if r["streak"] == "4+"}
names = ["ultrabullet", "bullet", "blitz", "rapid", "classical"]
desc = {"ultrabullet": "UltraBullet\n(15 s)", "bullet": "Bullet\n(1–2 min)", "blitz": "Blitz\n(3–5 min)",
        "rapid": "Rapid\n(10–15 min)", "classical": "Classical\n(30 min+)"}
fig, ax = plt.subplots(figsize=(10, 6.2))
ax.axhline(0, color=INK, linewidth=1)
vals = [float(spd[n]["meanResidual"]) * 100 for n in names]
errs = [1.96 * float(spd[n]["stdErr"]) * 100 for n in names]
ax.bar(range(len(names)), vals, color=ORANGE, width=0.6, yerr=errs, capsize=4, error_kw=dict(ecolor=INK, lw=1))
for i, (v, e) in enumerate(zip(vals, errs)):
    ax.annotate(f"{v:.1f}", (i, v - e), xytext=(0, -8), textcoords="offset points", ha="center", va="top",
                color=INK, fontsize=18)
ax.set_xticks(range(len(names)))
ax.set_xticklabels([desc[n] for n in names])
ax.set_ylabel("score vs expectation (percentage points)")
ax.set_ylim(min(vals) * 1.35, 1)
ax.grid(axis="x", visible=False)
save(fig, "tilt_speed")

# 2c. within-player check: after 4+ losses, compared with all games vs with the player's own other games
if (RES / "tilt_within_loss_speed.csv").exists():
    wsp = {r["speed"]: r for r in rows("tilt_within_loss_speed") if r["streak"] == "4+"}
    fig, ax = plt.subplots(figsize=(10, 6.2))
    ax.axhline(0, color=INK, linewidth=1)
    w = 0.38
    for i, (key, err, color, label) in enumerate([
            ("meanResidual", None, GRAY, "vs calibrated expectation"),
            ("meanWithin", "stdErrWithin", ORANGE, "vs the player's own other games")]):
        ys = [float(wsp[n][key]) * 100 for n in names]
        es = [1.96 * float(wsp[n][err]) * 100 for n in names] if err else None
        xs = [k + (i - 0.5) * (w + 0.02) for k in range(len(names))]
        ax.bar(xs, ys, width=w, color=color, label=label, yerr=es, capsize=4, error_kw=dict(ecolor=INK, lw=1))
    ax.set_xticks(range(len(names)))
    ax.set_xticklabels([desc[n] for n in names])
    ax.set_ylabel("score after 4+ losses (percentage points)")
    ax.grid(axis="x", visible=False)
    ax.legend(loc="lower left", fontsize=17)
    save(fig, "tilt_within")

# 3. rage-queue: performance by idle time before the next game, after a loss vs a win
idle = rows("tilt_idle_perf")
labels = ["<15 s", "15–60 s", "1–5 min", "5–30 min"]
order = ["a <15s", "b 15-60s", "c 1-5 min", "d 5-30 min"]
fig, ax = plt.subplots(figsize=(10, 6.2))
ax.axhline(0, color=INK, linewidth=1)
w = 0.38
for i, (res, color) in enumerate([("after loss", ORANGE), ("after win", BLUE)]):
    d = {r["idleBin"]: r for r in idle if r["prevResult"] == res}
    ys = [float(d[b]["meanResidual"]) * 100 if b in d else 0 for b in order]
    es = [1.96 * float(d[b]["stdErr"]) * 100 if b in d else 0 for b in order]
    xs = [k + (i - 0.5) * (w + 0.02) for k in range(len(order))]
    ax.bar(xs, ys, width=w, color=color, label=res, yerr=es, capsize=4, error_kw=dict(ecolor=INK, lw=1))
ax.set_xticks(range(len(order)))
ax.set_xticklabels(labels)
ax.set_xlabel("idle time before starting the next game")
ax.set_ylabel("score vs expectation (percentage points)")
ax.legend(loc="upper right", fontsize=17)
save(fig, "ragequeue")

# 4. stopping: share of games after which the session ends, by streak length
stop = rows("tilt_stop")
fig, ax = plt.subplots(figsize=(10, 6.2))
for kind, color, label in [("loss", ORANGE, "after the Nth loss in a row"), ("win", BLUE, "after the Nth win in a row")]:
    rs = sorted([r for r in stop if r["streakType"] == kind], key=lambda r: streak_order(r["streak"]))
    ax.plot([r["streak"] for r in rs], [float(r["stopRate"]) * 100 for r in rs], color=color, linewidth=2.5,
            marker="o", markersize=8, label=label)
ax.set_xlabel("streak length N")
ax.set_ylabel("players who end the session (%)")
ax.set_ylim(bottom=0)
ax.legend(loc="lower left", fontsize=17)
save(fig, "stopping")

# 5. churn: what the gradient-boosted model relies on
if not (RES / "churn_features.csv").exists():
    sys.exit(0)
feats = rows("churn_features")[:10][::-1]
pretty = {"daysSinceLast": "days since last game", "ratingChange": "rating change", "activeDays": "active days",
          "meanScore": "mean score", "sessions": "sessions", "meanElo": "mean rating", "games": "games played",
          "gamesPerSession": "games per session", "meanResidual": "score vs expectation",
          "blitzShare": "share of blitz", "bulletShare": "share of bullet",
          "shareSessionsEndOnLoss": "sessions ending on a loss", "residualAfter3Losses": "score after 3 losses",
          "maxLossStreak": "longest losing streak", "lastMonthShare": "share of games in August"}
tiltish = {"shareSessionsEndOnLoss", "residualAfter3Losses", "maxLossStreak", "meanResidual", "meanScore", "ratingChange"}
fig, ax = plt.subplots(figsize=(10, 6.2))
ax.barh([pretty.get(r["feature"], r["feature"]) for r in feats], [float(r["gbtImportance"]) for r in feats],
        color=[ORANGE if r["feature"] in tiltish else BLUE for r in feats], height=0.6)
ax.set_xlabel("importance in the gradient-boosted model")
ax.grid(axis="y", visible=False)
from matplotlib.patches import Patch
ax.legend(handles=[Patch(color=BLUE, label="activity"), Patch(color=ORANGE, label="results and streaks")],
          loc="lower right", fontsize=17)
save(fig, "churn_features")
