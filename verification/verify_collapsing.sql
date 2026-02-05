-- Verification Queries for CollapsingMergeTree Pipeline
-- Purpose: Validate that collapsing works correctly and data integrity is maintained

-- ============================================================================
-- SECTION 1: Verify Collapsing Works (sum(sign) per primary key = 1)
-- ============================================================================

-- 1.1 Property table: Each property should have sum(sign) = 1
SELECT
    'property_ch' AS table_name,
    count(*) AS total_rows,
    countIf(sign_sum = 1) AS valid_records,
    countIf(sign_sum != 1) AS invalid_records,
    countIf(sign_sum > 1) AS duplicates,
    countIf(sign_sum < 1) AS missing_records
FROM (
    SELECT tenant_id, property_id, sum(sign) AS sign_sum
    FROM property_ch
    GROUP BY tenant_id, property_id
);

-- 1.2 Unit table: Each unit should have sum(sign) = 1
SELECT
    'unit_ch' AS table_name,
    count(*) AS total_rows,
    countIf(sign_sum = 1) AS valid_records,
    countIf(sign_sum != 1) AS invalid_records
FROM (
    SELECT tenant_id, property_id, unit_id, sum(sign) AS sign_sum
    FROM unit_ch
    GROUP BY tenant_id, property_id, unit_id
);

-- 1.3 Owner table: Each owner should have sum(sign) = 1
SELECT
    'owner_ch' AS table_name,
    count(*) AS total_rows,
    countIf(sign_sum = 1) AS valid_records,
    countIf(sign_sum != 1) AS invalid_records
FROM (
    SELECT tenant_id, property_id, owner_uuid, sum(sign) AS sign_sum
    FROM owner_ch
    GROUP BY tenant_id, property_id, owner_uuid
);

-- 1.4 Address table: Each address should have sum(sign) = 1
SELECT
    'address_ch' AS table_name,
    count(*) AS total_rows,
    countIf(sign_sum = 1) AS valid_records,
    countIf(sign_sum != 1) AS invalid_records
FROM (
    SELECT tenant_id, property_id, sum(sign) AS sign_sum
    FROM address_ch
    GROUP BY tenant_id, property_id
);

-- 1.5 Demand table: Each demand should have sum(sign) = 1
SELECT
    'demand_ch' AS table_name,
    count(*) AS total_rows,
    countIf(sign_sum = 1) AS valid_records,
    countIf(sign_sum != 1) AS invalid_records
FROM (
    SELECT tenant_id, demand_id, sum(sign) AS sign_sum
    FROM demand_ch
    GROUP BY tenant_id, demand_id
);

-- 1.6 Demand Detail table: Each detail should have sum(sign) = 1
SELECT
    'demand_detail_ch' AS table_name,
    count(*) AS total_rows,
    countIf(sign_sum = 1) AS valid_records,
    countIf(sign_sum != 1) AS invalid_records
FROM (
    SELECT tenant_id, demand_id, tax_head_code, sum(sign) AS sign_sum
    FROM demand_detail_ch
    GROUP BY tenant_id, demand_id, tax_head_code
);


-- ============================================================================
-- SECTION 2: Validate No Duplicate Live Rows
-- ============================================================================

-- 2.1 Find any properties with multiple "live" rows (sign=1 without matching sign=-1)
SELECT
    'Properties with potential duplicates' AS check_name,
    count(*) AS count
FROM (
    SELECT tenant_id, property_id, sum(sign) AS live_count
    FROM property_ch
    GROUP BY tenant_id, property_id
    HAVING live_count > 1
);

-- 2.2 List specific duplicate properties (if any)
SELECT
    tenant_id,
    property_id,
    sum(sign) AS sign_sum,
    count(*) AS total_rows,
    countIf(sign = 1) AS positive_rows,
    countIf(sign = -1) AS negative_rows
FROM property_ch
GROUP BY tenant_id, property_id
HAVING sum(sign) > 1
LIMIT 10;


-- ============================================================================
-- SECTION 3: Validate Updates Properly Replace Prior State
-- ============================================================================

-- 3.1 Check version progression for properties that were updated
SELECT
    tenant_id,
    property_id,
    groupArray(version) AS versions,
    groupArray(sign) AS signs,
    count(*) AS row_count,
    sum(sign) AS final_count
FROM property_ch
GROUP BY tenant_id, property_id
HAVING count(*) > 1
ORDER BY row_count DESC
LIMIT 10;

-- 3.2 Verify that for updated records, we have proper +1/-1 pairs
SELECT
    'Update verification' AS check_name,
    countIf(row_count = 2 AND pos_count = 1 AND neg_count = 1) AS proper_single_updates,
    countIf(row_count > 2) AS multi_updates,
    countIf(row_count = 1) AS never_updated
FROM (
    SELECT
        tenant_id,
        property_id,
        count(*) AS row_count,
        countIf(sign = 1) AS pos_count,
        countIf(sign = -1) AS neg_count
    FROM property_ch
    GROUP BY tenant_id, property_id
);


-- ============================================================================
-- SECTION 4: Validate Mart Aggregates Match Expected Counts
-- ============================================================================

-- 4.1 Compare property count mart vs actual count
SELECT
    'Property count comparison' AS check_name,
    mart.total_properties AS mart_count,
    actual.total_properties AS actual_count,
    mart.total_properties = actual.total_properties AS matches
FROM (
    SELECT sum(property_count) AS total_properties
    FROM mart_property_counts_by_category
) mart,
(
    SELECT toUInt64(sum(sign)) AS total_properties
    FROM property_ch
) actual;

-- 4.2 Compare by tenant
SELECT
    COALESCE(m.tenant_id, a.tenant_id) AS tenant_id,
    COALESCE(m.mart_count, 0) AS mart_count,
    COALESCE(a.actual_count, 0) AS actual_count,
    COALESCE(m.mart_count, 0) = COALESCE(a.actual_count, 0) AS matches
FROM (
    SELECT tenant_id, sum(property_count) AS mart_count
    FROM mart_property_counts_by_category
    GROUP BY tenant_id
) m
FULL OUTER JOIN (
    SELECT tenant_id, toUInt64(sum(sign)) AS actual_count
    FROM property_ch
    GROUP BY tenant_id
) a ON m.tenant_id = a.tenant_id
ORDER BY tenant_id;

-- 4.3 Compare demand amounts
SELECT
    'Demand amount comparison' AS check_name,
    mart.total_tax AS mart_tax_amount,
    actual.total_tax AS actual_tax_amount,
    abs(mart.total_tax - actual.total_tax) < 0.01 AS matches
FROM (
    SELECT sum(total_tax_amount) AS total_tax
    FROM mart_demand_by_tax_head
) mart,
(
    SELECT sum(tax_amount * sign) AS total_tax
    FROM demand_detail_ch
) actual;


-- ============================================================================
-- SECTION 5: DAG Re-run Safety Verification
-- ============================================================================

-- 5.1 Check processing state tracking
SELECT
    entity_type,
    last_processed_time,
    batch_id,
    records_processed,
    processing_time
FROM processing_state
ORDER BY processing_time DESC
LIMIT 10;

-- 5.2 Verify raw events are marked as processed
SELECT
    'property_event_raw' AS table_name,
    count(*) AS total_events,
    countIf(processed = true) AS processed_events,
    countIf(processed = false) AS unprocessed_events
FROM property_event_raw
UNION ALL
SELECT
    'demand_event_raw' AS table_name,
    count(*) AS total_events,
    countIf(processed = true) AS processed_events,
    countIf(processed = false) AS unprocessed_events
FROM demand_event_raw;


-- ============================================================================
-- SECTION 6: Data Quality Checks
-- ============================================================================

-- 6.1 Properties without owners (should be minimal)
SELECT
    'Properties without owners' AS check_name,
    count(DISTINCT p.tenant_id, p.property_id) AS count
FROM (
    SELECT tenant_id, property_id
    FROM property_ch
    GROUP BY tenant_id, property_id
    HAVING sum(sign) > 0
) p
LEFT JOIN (
    SELECT tenant_id, property_id
    FROM owner_ch
    GROUP BY tenant_id, property_id
    HAVING sum(sign) > 0
) o ON p.tenant_id = o.tenant_id AND p.property_id = o.property_id
WHERE o.property_id IS NULL;

-- 6.2 Demands without matching properties
SELECT
    'Demands without properties' AS check_name,
    count(DISTINCT d.tenant_id, d.property_id) AS count
FROM (
    SELECT tenant_id, property_id
    FROM demand_ch
    GROUP BY tenant_id, property_id
    HAVING sum(sign) > 0
) d
LEFT JOIN (
    SELECT tenant_id, property_id
    FROM property_ch
    GROUP BY tenant_id, property_id
    HAVING sum(sign) > 0
) p ON d.tenant_id = p.tenant_id AND d.property_id = p.property_id
WHERE p.property_id IS NULL;

-- 6.3 Check for negative amounts (except rebates/exemptions)
SELECT
    'Negative tax amounts (excluding rebates)' AS check_name,
    count(*) AS count
FROM demand_detail_ch
WHERE sign = 1
    AND tax_amount < 0
    AND tax_head_category NOT IN ('REBATE', 'EXEMPTION', 'ADVANCE');


-- ============================================================================
-- SECTION 7: Performance Metrics
-- ============================================================================

-- 7.1 Row counts per table
SELECT
    'property_ch' AS table_name, count(*) AS total_rows, sum(sign) AS effective_rows
FROM property_ch
UNION ALL
SELECT
    'unit_ch', count(*), sum(sign)
FROM unit_ch
UNION ALL
SELECT
    'owner_ch', count(*), sum(sign)
FROM owner_ch
UNION ALL
SELECT
    'address_ch', count(*), sum(sign)
FROM address_ch
UNION ALL
SELECT
    'demand_ch', count(*), sum(sign)
FROM demand_ch
UNION ALL
SELECT
    'demand_detail_ch', count(*), sum(sign)
FROM demand_detail_ch;

-- 7.2 Data distribution by tenant
SELECT
    tenant_id,
    sum(sign) AS property_count
FROM property_ch
GROUP BY tenant_id
ORDER BY property_count DESC;

-- 7.3 Partition stats for property_ch
SELECT
    partition,
    count(*) AS rows,
    sum(sign) AS effective_rows
FROM property_ch
GROUP BY partition
ORDER BY partition;
