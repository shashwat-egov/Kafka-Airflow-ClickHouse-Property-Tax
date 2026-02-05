-- Migration 005: Mart Tables
-- Purpose: Layer 4 - Pre-aggregated analytical tables
-- Refreshed by Airflow using sum(sign) semantics
-- No FINAL clause used

-- Mart: Property Counts by Category
CREATE TABLE IF NOT EXISTS property_tax.mart_property_counts_by_category
(
    tenant_id String,
    usage_category String,
    property_type String,
    status String,
    property_count UInt64,
    total_land_area Decimal(18, 2),
    total_built_up_area Decimal(18, 2),
    refresh_time DateTime64(3) DEFAULT now64(3)
)
ENGINE = ReplacingMergeTree(refresh_time)
ORDER BY (tenant_id, usage_category, property_type, status)
SETTINGS index_granularity = 8192;

-- Mart: New Properties by Financial Year
CREATE TABLE IF NOT EXISTS property_tax.mart_new_properties_by_fy
(
    tenant_id String,
    financial_year String,
    month UInt8,
    usage_category String,
    property_count UInt64,
    total_land_area Decimal(18, 2),
    refresh_time DateTime64(3) DEFAULT now64(3)
)
ENGINE = ReplacingMergeTree(refresh_time)
ORDER BY (tenant_id, financial_year, month, usage_category)
SETTINGS index_granularity = 8192;

-- Mart: Demand Values by Tax Head
CREATE TABLE IF NOT EXISTS property_tax.mart_demand_by_tax_head
(
    tenant_id String,
    financial_year String,
    tax_head_code String,
    tax_head_category String,
    demand_count UInt64,
    total_tax_amount Decimal(18, 2),
    total_collected_amount Decimal(18, 2),
    pending_amount Decimal(18, 2),
    refresh_time DateTime64(3) DEFAULT now64(3)
)
ENGINE = ReplacingMergeTree(refresh_time)
ORDER BY (tenant_id, financial_year, tax_head_code, tax_head_category)
SETTINGS index_granularity = 8192;

-- Mart: Collections by Month
CREATE TABLE IF NOT EXISTS property_tax.mart_collections_by_month
(
    tenant_id String,
    financial_year String,
    collection_year UInt16,
    collection_month UInt8,
    business_service String,
    total_demand_amount Decimal(18, 2),
    total_collected_amount Decimal(18, 2),
    collection_percentage Decimal(5, 2),
    demand_count UInt64,
    fully_paid_count UInt64,
    refresh_time DateTime64(3) DEFAULT now64(3)
)
ENGINE = ReplacingMergeTree(refresh_time)
ORDER BY (tenant_id, financial_year, collection_year, collection_month, business_service)
SETTINGS index_granularity = 8192;

-- Mart: Defaulters List
CREATE TABLE IF NOT EXISTS property_tax.mart_defaulters
(
    tenant_id String,
    property_id String,
    consumer_code String,
    owner_name String,
    owner_mobile String,
    locality_name String,
    ward_code String,
    financial_year String,
    total_demand_amount Decimal(18, 2),
    total_collected_amount Decimal(18, 2),
    pending_amount Decimal(18, 2),
    days_overdue UInt32,
    last_payment_date Date,
    refresh_time DateTime64(3) DEFAULT now64(3)
)
ENGINE = ReplacingMergeTree(refresh_time)
ORDER BY (tenant_id, pending_amount DESC, property_id, financial_year)
SETTINGS index_granularity = 8192;

-- Mart: Property Summary by Locality
CREATE TABLE IF NOT EXISTS property_tax.mart_property_by_locality
(
    tenant_id String,
    locality_code String,
    locality_name String,
    ward_code String,
    property_count UInt64,
    active_property_count UInt64,
    total_units UInt64,
    total_land_area Decimal(18, 2),
    total_built_up_area Decimal(18, 2),
    residential_count UInt64,
    commercial_count UInt64,
    mixed_count UInt64,
    refresh_time DateTime64(3) DEFAULT now64(3)
)
ENGINE = ReplacingMergeTree(refresh_time)
ORDER BY (tenant_id, locality_code, ward_code)
SETTINGS index_granularity = 8192;

-- Mart: Revenue Dashboard Summary
CREATE TABLE IF NOT EXISTS property_tax.mart_revenue_dashboard
(
    tenant_id String,
    financial_year String,
    report_date Date,
    total_properties UInt64,
    total_demands UInt64,
    total_demand_amount Decimal(18, 2),
    total_collected_amount Decimal(18, 2),
    collection_efficiency Decimal(5, 2),
    new_properties_this_fy UInt64,
    pending_demands UInt64,
    pending_amount Decimal(18, 2),
    refresh_time DateTime64(3) DEFAULT now64(3)
)
ENGINE = ReplacingMergeTree(refresh_time)
ORDER BY (tenant_id, financial_year, report_date)
SETTINGS index_granularity = 8192;

-- Mart: Owner Analytics
CREATE TABLE IF NOT EXISTS property_tax.mart_owner_analytics
(
    tenant_id String,
    owner_type String,
    ownership_category String,
    owner_count UInt64,
    property_count UInt64,
    primary_owner_count UInt64,
    total_properties_owned UInt64,
    avg_properties_per_owner Decimal(10, 2),
    refresh_time DateTime64(3) DEFAULT now64(3)
)
ENGINE = ReplacingMergeTree(refresh_time)
ORDER BY (tenant_id, owner_type, ownership_category)
SETTINGS index_granularity = 8192;
