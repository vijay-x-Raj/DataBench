---
version: 1
slug: "src-app-page-tsx"
primary_target: "src/app/page.tsx"
related_targets: []
---

# Workbench Surface Brief

- **Target:** `apps/web/src/app/page.tsx`
- **Mode:** Operate (code-led)
- **Grounded in:** `PRODUCT.md`, `docs/architecture/04-api-websocket-contracts.md`

## Summary

- **Audience & Job:** Data practitioners inspecting ingested datasets (up to 10M–100M+ rows), diagnosing column health/distributions, browsing 500-row Arrow IPC slices, and inspecting step lineage.
- **Confirmed Behaviors:** First-run shows guided drop-zone + demo dataset generator inside the Profiler stage; clicking a historical Applied Step inspects read-only with a one-click "Fork branch from here" action; `Viewer` hides edit/transform actions.

## Direction contract

THESIS: A statistical monograph workbench where column profile distributions, health anomalies, and virtualised 500-row Arrow IPC slices align on one continuous ruled grid—refusing dark-slate BI dashboards and generic SaaS grey-and-cobalt templates.
OWN-WORLD: Swiss Statistical Yearbook — warm chalk paper (`#F6F5F0`), stone structural rails (`#EAE8E0`), ink-black typography and 1px hairline rules (`#18181B`), cobalt-blue (`#1F6FEB`) for compute/cache status, and signal vermilion (`#D63D22`) strictly for health alerts and active column selection; `Work Sans` paired with tabular `JetBrains Mono`.
STORY: Practitioners upload or launch a 1M+ row CSV, immediately read column health and proportional histogram cards above a virtualised Arrow grid, switch between `50k Sample` and `Full Dataset`, and inspect deep column diagnostics in the Right Inspector.
FIRST VIEWPORT: Fixed 46px ink-black top bar (`DATA WORKBENCH`, dataset selector, 6-mode nav, `Interactive: 50k | Full Dataset` toggle, query/job status) above a three-column shell: 256px left Schema Explorer + Applied Steps rail, centre resizable Split-Screen Profiler (horizontal column cards above virtualised grid, or guided CSV drop-zone when empty), and 296px Right Inspector.
FORM: Candidate 1 (`IMPECCABLE'S PICK`, Swiss Statistical Yearbook) · `seed:6c96f77837688d6f`.
FINISH: unreviewed and undocumented is unfinished; this build ends with the finish review, the verdict, DESIGN.md, and every shipping raster carrying its provenance
