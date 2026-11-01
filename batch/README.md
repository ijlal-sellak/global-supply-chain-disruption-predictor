# Module Batch - Spark SQL & KPI

**Responsable :** Membre 4 kawtar El-bay

**Objectif :** Calculer les indicateurs (KPI) sur les données archivées en Parquet.

## Commandes

### 1. Générer les données de test (Mock)
python batch/_mock_gen.py

### 2. Lancer les calculs des KPI
python batch/spark_sql_analysis.py --input batch/output/mock_silver.parquet

## Sorties
Les résultats sont exportés au format CSV dans le dossier `batch/output/` :
- `kpi_1_total_orders/` : Nombre d'expéditions.
- `kpi_2_avg_delay/` : Retard moyen.
- `kpi_3_late_rate/` : Taux de retard global.
- `kpi_4_by_country/` : Statistiques par pays.
- `kpi_5_by_mode/` : Statistiques par mode de transport.
