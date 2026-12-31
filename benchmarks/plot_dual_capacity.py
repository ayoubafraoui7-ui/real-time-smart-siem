"""Summarise sustained input rates and both clocks without mixing campaigns."""
import csv
from pathlib import Path
import matplotlib
matplotlib.use("Agg")
import matplotlib.pyplot as plt


def main():
    root = Path(__file__).resolve().parents[1] / "results"
    with (root/"dual_capacity.csv").open() as f:
        data = [r for r in csv.DictReader(f) if r["dual_passed"]=="True"]
    if not data:
        raise SystemExit("No complete dual-output measurements")
    fig, axes = plt.subplots(2,1,figsize=(11,7.5),sharex=True,
                             gridspec_kw={"height_ratios":[1.25,1]})
    x = range(len(data))
    slow = [min(float(r["slow_branch_eps"]),float(r["filter_eps"])) for r in data]
    axes[0].bar(x,slow,width=.6,color="#225679")
    for i,r in enumerate(data):
        target = float(r["target"])
        axes[0].plot([i-.34,i+.34],[target,target],color="#102b42",lw=2)
        axes[0].text(i,slow[i]+4,f"{slow[i]:.1f}".replace(".",","),ha="center")
    axes[0].set_ylim(0,max(slow)*1.2)
    axes[0].set_ylabel("Entrée la plus lente parmi les\nbranches lisant tout le flux (év./s)")
    for key, color, marker, title in [
        ("early_mean_s","#087560","o","Préalerte moyenne"),
        ("early_p95_s","#c36222","D","Préalerte P95")]:
        delays=[float(r[key]) for r in data]
        axes[1].scatter(x,delays,c=color,marker=marker,s=48,label=title)
        if key=="early_p95_s":
            for i,v in enumerate(delays):
                axes[1].text(i,v+.39,f"{v:.2f}".replace(".",","),ha="center",color=color)
    axes[1].set_ylim(0,max(float(r["early_p95_s"]) for r in data)*1.32)
    axes[1].legend(ncol=2,loc="upper left",frameon=False)
    axes[1].set_ylabel("Production → détection (s)")
    axes[1].set_xticks(list(x),[f"{r['target']}\n{r['run'][:4]}" for r in data])
    axes[1].set_xlabel("Cible (év./s) et début de l’identifiant d’essai")
    for ax in axes:
        ax.spines[["right","top"]].set_visible(False)
        ax.grid(axis="y",alpha=.17)
        ax.set_axisbelow(True)
    fig.suptitle("Mini-SIEM  |  Paliers de cinq minutes validés avec préalertes",fontsize=16,weight="bold")
    fig.tight_layout()
    fig.savefig(root/"dual_capacity.png",dpi=125)
    plt.close(fig)


if __name__=="__main__":
    main()
