-- DuckDB analytical queries over Hive-partitioned Parquet (`drained`)
-- and SQLite checkpoint (`pushed`).

-- 1. Per-domain crawl volume and body size summary
SELECT
    domain,
    COUNT(*) AS pages,
    ROUND(AVG(body_len), 1) AS avg_body_chars,
    MIN(body_len) AS min_body_chars,
    MAX(body_len) AS max_body_chars,
    SUM(CASE WHEN original_status = 200 AND cb_status = 200 THEN 1 ELSE 0 END) AS ok_200_pages
FROM drained
GROUP BY domain
ORDER BY pages DESC;

-- 2. Target HTTP status vs Crawlbase status distribution
SELECT
    original_status,
    cb_status,
    COUNT(*) AS pages,
    ROUND(100.0 * COUNT(*) / SUM(COUNT(*)) OVER (), 2) AS pct
FROM drained
GROUP BY original_status, cb_status
ORDER BY pages DESC;

-- 3. Pushed vs drained completeness check
SELECT
    COUNT(DISTINCT p.rid) AS pushed_rids,
    COUNT(DISTINCT d.rid) AS drained_rids,
    COUNT(DISTINCT p.rid) - COUNT(DISTINCT d.rid) AS missing_rids,
    ROUND(100.0 * COUNT(DISTINCT d.rid) / NULLIF(COUNT(DISTINCT p.rid), 0), 2) AS coverage_pct
FROM pushed p
LEFT JOIN drained d ON p.rid = d.rid;

-- 4. Partition and domain complexity tier summary
SELECT
    dt,
    COALESCE(domain_complexity, 'unknown') AS complexity_tier,
    COUNT(*) AS pages,
    ROUND(SUM(body_len) / 1024.0, 2) AS decoded_kib
FROM drained
GROUP BY dt, complexity_tier
ORDER BY dt DESC, pages DESC;
