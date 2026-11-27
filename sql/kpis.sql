-- =====================================================
-- GLOBAL SUPPLY CHAIN DISRUPTION PREDICTOR
-- WEEK 5 - MEMBER 4
-- KPI QUERIES
-- =====================================================

-- KPI 1: Total number of predictions

SELECT *
FROM v_week5_prediction_volume;


-- KPI 2: Distribution of predicted risks

SELECT *
FROM v_week5_risk_distribution;


-- KPI 3: Daily evolution of predictions

SELECT *
FROM v_week5_daily_risk
ORDER BY prediction_date;


-- KPI 4: Risk predictions by destination country

SELECT *
FROM v_week5_risk_by_country
ORDER BY risk_predictions DESC;


-- KPI 5: Predictions by model version

SELECT
    model_version,
    COUNT(*) AS total_predictions,
    COUNT(*) FILTER (WHERE predicted_late = 1)
        AS risk_predictions,
    ROUND(
        100.0 * AVG(predicted_late),
        2
    ) AS risk_percentage
FROM prediction_events
GROUP BY model_version
ORDER BY model_version;