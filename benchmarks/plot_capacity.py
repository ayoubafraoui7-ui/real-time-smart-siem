"""Visualize monitored lag and completed checkpoints using real samples only."""
from pathlib import Path
import sys
import matplotlib
matplotlib.use("Agg")
import matplotlib.pyplot as plt

ROOT = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(ROOT))
from scripts.live_report import R, rows, read, timestamp


def plot(label):
    report = read(R/f"{label}_report.json")
    manifest, = [read(p) for p in R.glob("live_benchmark_*_"+report["run"]+".json")]
    start = timestamp(manifest["started_at"])
    stages = manifest.get("stages") or [dict(start=start,end=timestamp(manifest["finished_at"]),
                                            rate=manifest["target_rate"],stopped=False)]
    samples = [s for s in rows(R/f"{label}.jsonl") if "lag" in s]
    fig, axes = plt.subplots(3,1,figsize=(11,7),sharex=True,layout="constrained",
                             gridspec_kw={"height_ratios":[1,2,1.5]})
    for s in stages:
        a,b=s["start"]-start,s["end"]-start
        axes[0].bar((a+b)/2,s["rate"],width=b-a,color="#1e5168")
        axes[0].text((a+b)/2,s["rate"]*0.5,str(s["rate"]),color="white",ha="center",va="center")
        for ax in axes:
            ax.axvline(b,color="#657884",ls="--",alpha=.55)
    axes[0].set_ylabel("Cible (év./s)")
    t=[s["time"]-start for s in samples]
    axes[1].stackplot(t,*[[s["lag"][i] for s in samples] for i in range(3)],
                      labels=["P0","P1","P2"],colors=["#205c78","#239b91","#efae50"])
    axes[1].legend(ncol=3,loc="upper left")
    axes[1].set_ylabel("Retard Kafka (év.)")
    checkpoints={s["checkpoint"]["id"]:s["checkpoint"] for s in samples if s["checkpoint"]
                 and s["checkpoint"]["trigger_timestamp"]/1000>=start}
    axes[2].plot([cp["latest_ack_timestamp"]/1000-start for cp in checkpoints.values()],
                 [cp["end_to_end_duration"]/1000 for cp in checkpoints.values()],".-",color="#246558")
    axes[2].axhline(10,color="#bd442b",ls=":",label="Intervalle configuré (10 s)")
    axes[2].legend()
    axes[2].set(xlabel="Temps depuis le début de la charge (s)",ylabel="Checkpoint (s)",ylim=(0,None))
    for ax in axes:
        ax.spines[["top","right"]].set_visible(False)
        ax.set_xlim(0,t[-1])
    fig.suptitle("Charge, retard et reprise du flux • "+report["run"],fontsize=15)
    fig.savefig(R/f"{label}_profile.png",dpi=150)
    plt.close(fig)


if __name__=="__main__":
    for label in sys.argv[1:]:
        plot(label)
