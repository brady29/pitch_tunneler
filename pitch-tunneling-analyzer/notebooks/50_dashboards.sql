-- Use your catalog/schema if different
USE CATALOG baseball;
USE tunneling;

-- Basic exploration
SELECT pitch_type, COUNT(*) AS n
FROM silver_pitch
GROUP BY 1
ORDER BY n DESC;

SELECT COUNT(*) AS pair_count FROM silver_pairs;
