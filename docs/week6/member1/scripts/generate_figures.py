
from pathlib import Path
import re

import pandas as pd
import matplotlib

matplotlib.use("Agg")

import matplotlib.pyplot as plt
from matplotlib.patches import FancyBboxPatch
from matplotlib.ticker import MaxNLocator

# ==========================================
# CONFIGURATION
# ==========================================

ROOT = Path(__file__).resolve().parents[1]
RESULTS = ROOT / "results"
FIGURES = ROOT / "figures"

FIGURES.mkdir(parents=True, exist_ok=True)

MONITORING = RESULTS / "monitoring" / "20261128_124630"
RESILIENCE = RESULTS / "resilience" / "20261128_141446"

plt.rcParams.update({
    "font.family": "DejaVu Sans",
    "font.size": 11,
    "axes.titlesize": 16,
    "axes.titleweight": "bold",
    "axes.labelsize": 11,
    "axes.spines.top": False,
    "axes.spines.right": False,
    "figure.facecolor": "white",
    "axes.facecolor": "white",
    "savefig.dpi": 300
})

BLUE = "#2563EB"
NAVY = "#172554"
GREEN = "#16A34A"
RED = "#DC2626"
ORANGE = "#F59E0B"
PURPLE = "#7C3AED"
GRAY = "#64748B"

# ==========================================
# LOAD EXPERIMENTAL DATA
# ==========================================

resources = pd.read_csv(
    MONITORING / "resource_metrics.csv",
    encoding="utf-8-sig"
)

resilience = pd.read_csv(
    RESILIENCE / "resilience_results.csv",
    encoding="utf-8-sig"
)

shutdown = pd.read_csv(
    RESILIENCE / "shutdown_exit_codes.csv",
    encoding="utf-8-sig"
)

smoke = pd.read_csv(
    RESULTS / "smoke_test_v2_results.csv",
    encoding="utf-8-sig"
)

assert len(resources) == 24
assert resources["Container"].nunique() == 8
assert len(resilience) == 5
assert len(smoke) == 8

# ==========================================
# DATA PREPROCESSING
# ==========================================

def memory_to_mib(value):
    usage = value.split("/")[0].strip()

    match = re.fullmatch(
        r"([\d.]+)\s*(B|KiB|MiB|GiB|TiB)",
        usage
    )

    if not match:
        raise ValueError(f"Invalid memory value: {value}")

    number = float(match.group(1))
    unit = match.group(2)

    factors = {
        "B": 1 / 1024**2,
        "KiB": 1 / 1024,
        "MiB": 1,
        "GiB": 1024,
        "TiB": 1024**2
    }

    return number * factors[unit]


resources["MemoryMiB"] = resources[
    "MemoryUsage"
].apply(memory_to_mib)

resources["CPUPercent"] = (
    resources["CPU"]
    .str.replace("%", "", regex=False)
    .astype(float)
)

names = {
    "hdfs-namenode": "NameNode",
    "hdfs-datanode-1": "DataNode 1",
    "hdfs-datanode-2": "DataNode 2",
    "kafka": "Kafka",
    "spark-master": "Spark Master",
    "spark-worker-1": "Spark Worker 1",
    "spark-worker-2": "Spark Worker 2",
    "supply-chain-postgres": "PostgreSQL"
}

resources["Service"] = resources["Container"].map(names)

assert resources["Service"].notna().all()

summary = resources.groupby("Service").agg(
    MeanMemoryMiB=("MemoryMiB", "mean"),
    MeanCPU=("CPUPercent", "mean"),
    MaxCPU=("CPUPercent", "max")
)

summary.to_csv(
    RESULTS / "resource_summary.csv",
    float_format="%.3f"
)

# ==========================================
# SAVE FIGURE
# ==========================================

def save(fig, filename):
    fig.savefig(
        FIGURES / filename,
        bbox_inches="tight",
        facecolor="white",
        dpi=300
    )

    plt.close(fig)

    print(f"[PASS] {filename}")


def footer(fig, text):
    fig.text(
        0.5, 0.01,
        text,
        ha="center",
        fontsize=9,
        color=GRAY
    )

# ==========================================
# FIGURE 1 - INFRASTRUCTURE ARCHITECTURE
# ==========================================

fig, ax = plt.subplots(figsize=(15, 9))

ax.set_xlim(0, 15)
ax.set_ylim(0, 10)
ax.axis("off")

ax.set_title(
    "Global Supply Chain Disruption Predictor\n"
    "Architecture de l'infrastructure - Week 6",
    color=NAVY,
    pad=20
)

network = FancyBboxPatch(
    (0.4, 0.6), 14.2, 8.4,
    boxstyle="round,pad=0.1",
    edgecolor=BLUE,
    facecolor="#F8FAFC",
    linestyle="--",
    linewidth=2
)

ax.add_patch(network)

ax.text(
    7.5, 8.7,
    "Docker Network - bigdata-network",
    ha="center",
    fontweight="bold",
    color=NAVY
)


def node(x, y, w, h, title, detail, color):
    box = FancyBboxPatch(
        (x, y), w, h,
        boxstyle="round,pad=0.08",
        facecolor=color,
        edgecolor="white",
        linewidth=2
    )

    ax.add_patch(box)

    ax.text(
        x + w / 2, y + h * 0.65,
        title,
        ha="center",
        va="center",
        color="white",
        fontweight="bold",
        fontsize=12
    )

    ax.text(
        x + w / 2, y + h * 0.27,
        detail,
        ha="center",
        va="center",
        color="white",
        fontsize=10
    )


def arrow(start, end, label=None, offset=(0, 0.18)):
    ax.annotate(
        "",
        xy=end,
        xytext=start,
        arrowprops={
            "arrowstyle": "->",
            "color": GRAY,
            "lw": 1.8
        }
    )

    if label:
        x = (start[0] + end[0]) / 2
        y = (start[1] + end[1]) / 2

        ax.text(
            x + offset[0],
            y + offset[1],
            label,
            ha="center",
            fontsize=9,
            color=NAVY,
            bbox={
                "facecolor": "white",
                "edgecolor": "none",
                "pad": 2
            }
        )


node(0.9, 6.4, 3, 1.3,
     "Kafka", "9092 / 9094", ORANGE)

node(6, 6.4, 3, 1.3,
     "Spark Master", "7077 / 8080", BLUE)

node(10.9, 6.4, 3, 1.3,
     "PostgreSQL", "5432 / 5433", PURPLE)

node(4.5, 3.8, 2.8, 1.3,
     "Spark Worker 1", "1 core - 1 GiB", BLUE)

node(7.7, 3.8, 2.8, 1.3,
     "Spark Worker 2", "1 core - 1 GiB", BLUE)

node(6, 1.0, 3, 1.3,
     "HDFS NameNode", "9000 / 9870", GREEN)

node(0.9, 1.0, 3, 1.3,
     "DataNode 1", "Persistent volume", GREEN)

node(10.9, 1.0, 3, 1.3,
     "DataNode 2", "Persistent volume", GREEN)

arrow((3.9, 7.05), (6, 7.05), "Ingestion")
arrow((9, 7.05), (10.9, 7.05), "SQL")

arrow((6.8, 6.4), (5.9, 5.1))
arrow((8.2, 6.4), (9.1, 5.1))

arrow((5.9, 3.8), (7.0, 2.3))
arrow((9.1, 3.8), (8.0, 2.3))

arrow((3.9, 1.65), (6, 1.65), "HDFS RPC")
arrow((10.9, 1.65), (9, 1.65), "HDFS RPC")

footer(
    fig,
    "Architecture logique : 8 services, "
    "2 Spark Workers, 2 DataNodes, 5 volumes persistants."
)

save(fig, "01_infrastructure_architecture.png")

# ==========================================
# FIGURE 2 - MEMORY USAGE
# ==========================================

memory = summary["MeanMemoryMiB"].sort_values()

fig, ax = plt.subplots(figsize=(11, 6))

bars = ax.barh(
    memory.index,
    memory.values,
    color=BLUE,
    height=0.62
)

ax.bar_label(
    bars,
    fmt="%.1f MiB",
    padding=5
)

ax.set_xlim(0, memory.max() * 1.25)
ax.set_xlabel("Consommation mémoire moyenne (MiB)")
ax.set_title("Consommation mémoire par service")
ax.grid(axis="x", alpha=0.2)
ax.set_axisbelow(True)

total_memory = memory.sum()

footer(
    fig,
    f"3 échantillons par service | "
    f"Mémoire totale moyenne : {total_memory / 1024:.2f} GiB "
    "| Infrastructure au repos"
)

fig.tight_layout(rect=(0, 0.05, 1, 1))

save(fig, "02_memory_usage.png")

# ==========================================
# FIGURE 3 - CPU USAGE
# ==========================================

fig, ax = plt.subplots(figsize=(12, 6))

for service, group in resources.groupby("Service"):
    group = group.sort_values("Sample")

    ax.plot(
        group["Sample"],
        group["CPUPercent"],
        marker="o",
        linewidth=2,
        label=service
    )

ax.set_title("Évolution de l'utilisation CPU")
ax.set_xlabel("Échantillon")
ax.set_ylabel("CPU Docker (%)")
ax.set_xticks([1, 2, 3])
ax.grid(alpha=0.2)

ax.legend(
    loc="upper right",
    ncol=2,
    fontsize=9
)

footer(
    fig,
    "Monitoring du 28/11/2026 - "
    "Trois observations, sans charge contrôlée."
)

fig.tight_layout(rect=(0, 0.05, 1, 1))

save(fig, "03_cpu_usage.png")

# ==========================================
# FIGURE 4 - RESILIENCE DURATION
# ==========================================

fig, ax = plt.subplots(figsize=(11, 6))

bars = ax.bar(
    resilience["Scenario"],
    resilience["DurationSeconds"],
    color=[
        GREEN if status == "PASS" else RED
        for status in resilience["Status"]
    ],
    width=0.6
)

ax.bar_label(
    bars,
    fmt="%.2f s",
    padding=5
)

ax.set_ylim(
    0,
    resilience["DurationSeconds"].max() * 1.2
)

ax.set_ylabel("Durée totale du scénario (secondes)")
ax.set_title("Tests automatisés de résilience")
ax.grid(axis="y", alpha=0.2)
ax.set_axisbelow(True)

ax.set_xticks(
    range(5),
    [
        "R01\nKafka",
        "R02\nPostgreSQL",
        "R03\nSpark",
        "R04\nInfrastructure",
        "R05\nConfiguration"
    ]
)

footer(
    fig,
    "5/5 scénarios réussis | "
    "Durées incluant les vérifications fonctionnelles."
)

fig.tight_layout(rect=(0, 0.05, 1, 1))

save(fig, "04_resilience_duration.png")

# ==========================================
# FIGURE 5 - SHUTDOWN COMPARISON
# ==========================================

# Initial manual test: 6 exit codes 137,
# 1 exit code 143 and 1 exit code 0.

before = {
    137: 6,
    143: 1,
    0: 1
}

after = shutdown["ExitCode"].value_counts().to_dict()

fig, ax = plt.subplots(figsize=(9, 6))

bottom = [0, 0]

for code, color, label in [
    (137, RED, "137 - SIGKILL"),
    (143, BLUE, "143 - SIGTERM"),
    (0, GREEN, "0 - Sortie normale")
]:
    values = [
        before.get(code, 0),
        after.get(code, 0)
    ]

    bars = ax.bar(
        ["Avant correction", "Après correction"],
        values,
        bottom=bottom,
        color=color,
        width=0.5,
        label=label
    )

    ax.bar_label(
        bars,
        labels=[str(v) if v else "" for v in values],
        label_type="center",
        color="white",
        fontweight="bold",
        fontsize=13
    )

    bottom = [
        a + b for a, b in zip(bottom, values)
    ]

ax.set_ylim(0, 9)
ax.set_ylabel("Nombre de conteneurs")
ax.set_title("Codes de sortie avant et après correction")
ax.yaxis.set_major_locator(MaxNLocator(integer=True))
ax.legend(loc="upper center", ncol=3, fontsize=9)

footer(
    fig,
    "Aucun code 137 ni OOMKilled après correction."
)

fig.tight_layout(rect=(0, 0.05, 1, 1))

save(fig, "05_shutdown_comparison.png")

# ==========================================
# FIGURE 6 - STARTUP COMPARISON
# ==========================================

def read_duration(filename):
    text = (RESILIENCE / filename).read_text(
        encoding="utf-8-sig"
    )

    return float(
        text.strip().split("=")[-1].replace(",", ".")
    )


startup_seconds = read_duration("startup_duration.txt")
shutdown_seconds = read_duration("shutdown_duration.txt")

# Earlier manually measured startup durations.

startup_values = [
    212.49,
    165.39,
    startup_seconds
]

fig, ax = plt.subplots(figsize=(10, 6))

bars = ax.bar(
    [
        "Avant correction",
        "Après correction\nTest manuel",
        "Après correction\nTest automatisé"
    ],
    startup_values,
    color=[GRAY, BLUE, GREEN],
    width=0.55
)

ax.bar_label(
    bars,
    fmt="%.2f s",
    padding=5
)

ax.set_ylim(0, max(startup_values) * 1.25)
ax.set_ylabel("Durée de démarrage (secondes)")
ax.set_title("Évolution des durées de démarrage")
ax.grid(axis="y", alpha=0.2)
ax.set_axisbelow(True)

reduction = (
    1 - startup_seconds / startup_values[0]
) * 100

footer(
    fig,
    f"Réduction observée : {reduction:.2f}% | "
    "Exécutions distinctes, sans benchmark contrôlé."
)

fig.tight_layout(rect=(0, 0.05, 1, 1))

save(fig, "06_startup_comparison.png")

# ==========================================
# FIGURE 7 - VALIDATION SUMMARY
# ==========================================

smoke_pass = int((smoke["Status"] == "PASS").sum())
resilience_pass = int(
    (resilience["Status"] == "PASS").sum()
)

fig, ax = plt.subplots(figsize=(10, 6))

labels = ["Smoke Test V2", "Résilience automatisée"]

passed = [smoke_pass, resilience_pass]

failed = [
    len(smoke) - smoke_pass,
    len(resilience) - resilience_pass
]

bars = ax.barh(
    labels,
    passed,
    color=GREEN,
    height=0.45,
    label="PASS"
)

ax.barh(
    labels,
    failed,
    left=passed,
    color=RED,
    height=0.45,
    label="FAIL"
)

ax.bar_label(
    bars,
    labels=[
        f"{smoke_pass}/{len(smoke)} PASS",
        f"{resilience_pass}/{len(resilience)} PASS"
    ],
    padding=8,
    fontweight="bold"
)

ax.set_xlim(0, 10)
ax.set_xlabel("Nombre de contrôles")
ax.set_title("Synthèse de la validation technique")
ax.xaxis.set_major_locator(MaxNLocator(integer=True))
ax.legend(loc="lower right")
ax.grid(axis="x", alpha=0.2)
ax.set_axisbelow(True)

footer(
    fig,
    "R06 (Streaming et checkpoints) "
    "non inclus dans les scénarios exécutés."
)

fig.tight_layout(rect=(0, 0.05, 1, 1))

save(fig, "07_validation_summary.png")


print()
print("=" * 55)
print("WEEK 6 - FIGURES GENERATION")
print("=" * 55)

print(f"Monitoring records: {len(resources)}")
print(f"Services: {resources['Service'].nunique()}")
print(f"Average total memory: {total_memory:.2f} MiB")
print(f"Average total memory: {total_memory / 1024:.2f} GiB")
print(f"Shutdown duration: {shutdown_seconds:.2f} s")
print(f"Startup duration: {startup_seconds:.2f} s")
print(f"Observed startup reduction: {reduction:.2f}%")
print(f"Smoke tests: {smoke_pass}/{len(smoke)}")
print(f"Resilience tests: {resilience_pass}/{len(resilience)}")
print(f"Output directory: {FIGURES}")

print("FIGURES GENERATION: PASS")
