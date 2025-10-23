# Pitch Tunneling Analyzer (Databricks)

End-to-end Databricks project (Bronze→Silver→Gold) to quantify **pitch tunneling** using public Statcast data.

## Quick Start
1) Import this repo into **Databricks Repos**.
2) Open `notebooks/10_ingest_statcast.py` and run once (smoke-test landing).
3) Create a **DLT pipeline** pointing to `dlt/pipeline.py`.
4) Run `notebooks/30_features_gold.py` to materialize `gold_tunnel_features`.
5) Open `notebooks/50_dashboards.sql` in Databricks SQL to explore data.

## Medallion
- **Bronze**: `bronze_statcast_pitch` (raw), `bronze_schedule` (optional)
- **Silver**: `silver_pitch`, `silver_pairs`
- **Gold**: `gold_tunnel_features`, `gold_tunnel_scores` (later)

## Notes
- Default storage assumes **Unity Catalog Volumes**; toggle in `00_config.py`.
- Outbound internet must be allowed for `pybaseball`.
