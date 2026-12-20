import json
import matplotlib.pyplot as plt
from common import ROOT

in_json = ROOT / "reports/lab1/e1_parallel_results.json"
out_fig = ROOT / "reports/lab1/figures/e1_comparison.png"
out_fig.parent.mkdir(parents=True, exist_ok=True)

with open(in_json, "r", encoding="utf-8") as f:
    data = json.load(f)

configs = [r["master"] for r in data["results"]]
medians = [r["median_sec"] for r in data["results"]]

plt.figure(figsize=(6, 4))
bars = plt.bar(configs, medians, color=["#4C72B0", "#55A868"], width=0.45)
plt.ylabel("Thời gian thực thi trung vị - Median (giây)")
plt.title("So sánh thời gian chạy Workload Spark: local[1] vs local[2]")
plt.ylim(0, max(medians) * 1.25)
plt.grid(axis="y", linestyle="--", alpha=0.5)

for bar, val in zip(bars, medians):
    plt.text(bar.get_x() + bar.get_width()/2, val + max(medians)*0.03,
             f"{val:.4f} s", ha="center", va="bottom", fontweight="bold")

plt.tight_layout()
plt.savefig(out_fig, dpi=200)
print("Đã lưu biểu đồ tại:", out_fig)
