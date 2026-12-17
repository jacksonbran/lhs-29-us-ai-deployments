-- ============================================================================
-- Locked 3-Table Relational Learning-Cycle Schema (Phase 3)
-- Health Data Management & Analytics | 29 US Clinical AI Deployments
-- ============================================================================

CREATE TABLE IF NOT EXISTS object (
    object_id TEXT PRIMARY KEY,
    paper_id TEXT NOT NULL,
    object_type TEXT NOT NULL,      -- Artifact, Evaluation, Publication, Site, Agent
    name TEXT,
    identifier TEXT,                -- NCT ID, DOI, FDA K/DEN number, IRB number
    attributes_json TEXT
);

CREATE TABLE IF NOT EXISTS event (
    event_id TEXT PRIMARY KEY,
    paper_id TEXT NOT NULL,
    event_type TEXT NOT NULL,       -- 6 core types + register + adjudicated extensions
    status_code TEXT NOT NULL,      -- 'D' (dated), 'u' (undated), '-' (no evidence)
    event_date TEXT,                -- ISO YYYY-MM-DD
    date_precision TEXT,            -- 'day', 'month', 'year'
    outcome TEXT,                   -- e.g., approved/revise/denied; continued/revised/retired
    source_url TEXT,
    date_basis TEXT,
    is_extension INTEGER DEFAULT 0
);

CREATE TABLE IF NOT EXISTS event_object (
    event_id TEXT NOT NULL,
    object_id TEXT NOT NULL,
    role TEXT NOT NULL,
    PRIMARY KEY (event_id, object_id, role),
    FOREIGN KEY (event_id) REFERENCES event(event_id),
    FOREIGN KEY (object_id) REFERENCES object(object_id)
);

-- ============================================================================
-- Locked Indicator Query Library (Zero Row-Specific Logic)
-- ============================================================================

WITH step_dates AS (
    SELECT
        paper_id,
        MAX(CASE WHEN event_type = 'develop_validate' AND status_code = 'D' THEN event_date END) AS d_dev,
        MAX(CASE WHEN event_type = 'review'           AND status_code = 'D' THEN event_date END) AS d_rev,
        MAX(CASE WHEN event_type = 'deploy_or_start'  AND status_code = 'D' THEN event_date END) AS d_dep,
        MAX(CASE WHEN event_type = 'evaluation_end'   AND status_code = 'D' THEN event_date END) AS d_end,
        MAX(CASE WHEN event_type = 'disseminate'      AND status_code = 'D' THEN event_date END) AS d_pub,
        MAX(CASE WHEN event_type = 'reassess'         AND status_code = 'D' THEN event_date END) AS d_post,
        MAX(CASE WHEN event_type = 'register'         AND status_code = 'D' THEN event_date END) AS d_reg,
        MAX(CASE WHEN event_type = 'reassess' THEN status_code END) AS post_status,
        MAX(CASE WHEN event_type = 'reassess' THEN outcome END) AS post_outcome,
        SUM(CASE WHEN event_type IN ('develop_validate','review','deploy_or_start',
                                     'evaluation_end','disseminate','reassess')
                  AND status_code = 'D' THEN 1 ELSE 0 END) AS C2_transitions_dated
    FROM event
    GROUP BY paper_id
),
design_info AS (
    SELECT
        paper_id,
        MAX(CASE WHEN object_type = 'Evaluation' THEN json_extract(attributes_json, '$.design_tier') END) AS R1_design_tier
    FROM object
    GROUP BY paper_id
)
SELECT
    s.paper_id,
    CASE WHEN s.d_dev IS NOT NULL AND s.d_dep IS NOT NULL
         THEN CAST(julianday(s.d_dep) - julianday(s.d_dev) AS INTEGER) END AS T1_dev_to_deploy_d,
    CASE WHEN s.d_dep IS NOT NULL AND s.d_end IS NOT NULL
         THEN CAST(julianday(s.d_end) - julianday(s.d_dep) AS INTEGER) END AS T2a_eval_duration_d,
    CASE WHEN s.d_rev IS NOT NULL AND s.d_dep IS NOT NULL
         THEN CAST(julianday(s.d_dep) - julianday(s.d_rev) AS INTEGER) END AS T2b_approval_to_start_d,
    CASE WHEN s.d_end IS NOT NULL AND s.d_pub IS NOT NULL
         THEN CAST(julianday(s.d_pub) - julianday(s.d_end) AS INTEGER) END AS T3_end_to_publish_d,
    CASE WHEN s.d_reg IS NOT NULL AND s.d_dep IS NOT NULL
         THEN CAST(julianday(s.d_reg) - julianday(s.d_dep) AS INTEGER) END AS T4_registration_lag_d,
    CASE WHEN s.post_status IN ('D', 'u') AND s.post_outcome IS NOT NULL AND s.post_outcome != 'unknown'
         THEN 'yes'
         WHEN s.post_status IN ('D', 'u') THEN 'yes_unspecified'
         ELSE 'unknown' END AS C1_loop_closed,
    s.C2_transitions_dated,
    COALESCE(d.R1_design_tier, 'unspecified') AS R1_design_tier,
    CASE WHEN s.post_outcome IN ('continued', 'revised', 'scaled', 'commercialized') THEN 'yes'
         WHEN s.post_outcome IN ('retired', 'discontinued') THEN 'no'
         ELSE 'unknown' END AS S1_sustained
FROM step_dates s
LEFT JOIN design_info d ON s.paper_id = d.paper_id
ORDER BY s.paper_id;
