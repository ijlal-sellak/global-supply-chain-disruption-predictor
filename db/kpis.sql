
-- KPI 1 : volume total des commandes analysees
SELECT
    COUNT(*) AS total_orders
FROM prediction_events;


-- KPI 2 : nombre et pourcentage de commandes
-- pour lesquelles le modele predit un retard
SELECT
    COUNT(*) AS total_orders,
    COUNT(*) FILTER (WHERE predicted_late = 1) AS predicted_late_orders,
    ROUND(
        100.0 * AVG(predicted_late),
        2
    ) AS predicted_risk_rate_percent
FROM prediction_events;


-- KPI 3 : evolution quotidienne des predictions a risque
SELECT
    DATE(event_time) AS prediction_date,
    COUNT(*) AS total_orders,
    COUNT(*) FILTER (WHERE predicted_late = 1) AS predicted_late_orders
FROM prediction_events
WHERE event_time IS NOT NULL
GROUP BY DATE(event_time)
ORDER BY prediction_date;


-- KPI 4 : comparaison par version du modele
SELECT
    model_version,
    COUNT(*) AS total_predictions,
    COUNT(*) FILTER (WHERE predicted_late = 1) AS predicted_late_orders,
    ROUND(100.0 * AVG(predicted_late), 2) AS predicted_risk_rate_percent,
    ROUND(AVG(risk_score)::numeric, 4) AS average_risk_score
FROM prediction_events
GROUP BY model_version
ORDER BY model_version;


-- KPI 5 : repartition par topic Kafka
SELECT
    source_topic,
    COUNT(*) AS total_predictions,
    COUNT(*) FILTER (WHERE predicted_late = 1) AS predicted_late_orders
FROM prediction_events
GROUP BY source_topic
ORDER BY total_predictions DESC;
