"""Plot the two actual detection times of the same triggering events."""
import json
import sys
from pathlib import Path
import matplotlib
matplotlib.use("Agg")
import matplotlib.pyplot as plt


def plot(path):
    report = json.loads(path.read_text())
    if report["matched"] != report["expected"] or report["failed"] or report["restored"] or any(report["lag"]):
        raise ValueError("Use a complete, stable campaign")
    rows = sorted(report["pairs"], key=lambda p:p["produced_at"])
    fig, ax = plt.subplots(figsize=(11,5.6))
    x = list(range(1,len(rows)+1))
    ax.vlines(x, [r["early_s"] for r in rows], [r["final_s"] for r in rows],
              color="#c1cdd5", lw=1.6)
    for key, title, color in [("early","Préalerte","#087e68"),("final","Alerte définitive","#25527b")]:
        stats = report[key]
        legend = f"{title}   ·   moyenne {stats['mean']:.2f} s   ·   P95 {stats['p95']:.2f} s"
        ax.scatter(x, [r[key+"_s"] for r in rows], color=color, label=legend.replace(".",","), s=36)
    ax.set_ylim(bottom=0)
    ax.set_ylabel("Production → détection (secondes)")
    ax.set_xlabel("Événements déclencheurs par ordre de production")
    ax.grid(axis="y",alpha=.2)
    ax.spines[["top","right"]].set_visible(False)
    fig.suptitle(f"Délais de détection pour {len(rows)} événements identiques", fontsize=17, weight="bold")
    fig.legend(loc="upper center", bbox_to_anchor=(.5,.91), ncol=2, frameon=False)
    fig.text(.075,.025,f"Mini-SIEM   /   {report['run']}   /   {report['actual_eps']:.2f} événements/s   /   12 IP, seuils de 3, 5 et 20 échecs".replace(".",","),color="#3d5367")
    fig.tight_layout(rect=(0,.06,1,.87))
    fig.savefig(path.with_suffix(".png"),dpi=125)
    plt.close(fig)


if __name__=="__main__":
    plot(Path(sys.argv[1]))
