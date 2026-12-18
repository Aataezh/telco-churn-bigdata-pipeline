
CREATE OR REPLACE VIEW vw_latest_predictions AS
SELECT DISTINCT ON (customer_id) *
FROM predictions
ORDER BY customer_id, processed_at DESC, event_id DESC;

CREATE OR REPLACE VIEW vw_churn_alerts AS
SELECT *
FROM vw_latest_predictions
WHERE churn_probability > 0.75;

CREATE OR REPLACE VIEW vw_realtime_kpis AS
SELECT
    COUNT(*) AS total_clients,
    COUNT(*) FILTER (WHERE prediction = 1) AS clients_a_risque,
    COUNT(*) FILTER (WHERE prediction = 0) AS clients_fideles,
    COUNT(*) FILTER (WHERE churn_probability > 0.75) AS alertes,
    ROUND(AVG(churn_probability)::numeric * 100, 2) AS score_moyen_pct,
    SUM(monthly_charges) FILTER (
        WHERE churn_probability > 0.75
    ) AS revenu_mensuel_expose
FROM vw_latest_predictions;

CREATE OR REPLACE VIEW vw_risk_by_contract AS
SELECT
    contract,
    COUNT(*) AS clients,
    COUNT(*) FILTER (WHERE prediction = 1) AS clients_a_risque,
    COUNT(*) FILTER (WHERE churn_probability > 0.75) AS alertes,
    ROUND(AVG(churn_probability)::numeric * 100, 2) AS score_moyen_pct
FROM vw_latest_predictions
GROUP BY contract;

CREATE OR REPLACE VIEW vw_streaming_performance AS
SELECT
    COUNT(*) AS total_evenements,
    COUNT(DISTINCT event_id) AS evenements_uniques,
    COUNT(*) - COUNT(DISTINCT event_id) AS doublons,
    ROUND(MIN(EXTRACT(EPOCH FROM
        (processed_at - event_time)))::numeric, 2) AS latence_min_s,
    ROUND(AVG(EXTRACT(EPOCH FROM
        (processed_at - event_time)))::numeric, 2) AS latence_moy_s,
    ROUND(MAX(EXTRACT(EPOCH FROM
        (processed_at - event_time)))::numeric, 2) AS latence_max_s
FROM predictions;

CREATE INDEX IF NOT EXISTS idx_predictions_customer_time
ON predictions(customer_id, processed_at DESC);

CREATE INDEX IF NOT EXISTS idx_predictions_event_id
ON predictions(event_id);

CREATE INDEX IF NOT EXISTS idx_predictions_probability
ON predictions(churn_probability);

