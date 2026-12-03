# Figures and tables for the paper

`make_figures_and_tables.py` produces the figures and CSV tables of the ingestion experiment reported in the
ACREE paper (experiment `full-20261203T025041`) from the stored results. It only reads the results folder.

```bash
python3 paper/make_figures_and_tables.py results/full-20261203T025041 <output folder> <screenshot folder>
```

Outputs: `figures/` (open-model latency, closed-model throughput, fault recovery, as 300-dpi PNG and PDF) and
`tables/` (per condition, fault scenarios, server background load, all runs). The screenshot folder holds the
three app screenshots used for the paper's Figure 9 composite; they are not part of this repository.
Requires Python 3 with matplotlib and Pillow.
