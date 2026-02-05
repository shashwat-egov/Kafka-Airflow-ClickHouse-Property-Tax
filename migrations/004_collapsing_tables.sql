-- Migration 004: CollapsingMergeTree Tables
-- Purpose: Layer 3 - Entity tables with sign-based collapsing
-- Engine: CollapsingMergeTree(sign)
-- Airflow inserts +1/-1 rows for INSERT/UPDATE operations

-- Property Table
-- Primary Key: (tenant_id, property_id)
CREATE TABLE IF NOT EXISTS property_tax.property_ch
(
    -- Primary Key Columns
    tenant_id String,
    property_id String,

    -- Property Details
    property_type String,
    usage_category String,
    usage_sub_category String,
    property_sub_type String,
    ownership_category String,
    status String,

    -- Financial Info
    land_area Decimal(18, 2),
    super_built_up_area Decimal(18, 2),
    no_of_floors UInt8,

    -- Location
    locality_code String,
    ward_code String,
    zone_code String,

    -- Timestamps
    created_time DateTime64(3),
    last_modified_time DateTime64(3),

    -- Additional metadata
    created_by String,
    last_modified_by String,
    acknowledgement_number String,
    assessment_number String,
    financial_year String,
    source String,
    channel String,

    -- Version for optimistic locking
    version UInt64 DEFAULT 1,

    -- Collapsing sign
    sign Int8
)
ENGINE = CollapsingMergeTree(sign)
PARTITION BY toYYYYMM(last_modified_time)
ORDER BY (tenant_id, property_id)
SETTINGS index_granularity = 8192;

-- Unit Table (flattened from property.units array)
-- Primary Key: (tenant_id, property_id, unit_id)
CREATE TABLE IF NOT EXISTS property_tax.unit_ch
(
    -- Primary Key Columns
    tenant_id String,
    property_id String,
    unit_id String,

    -- Unit Details
    floor_no Int8,
    unit_type String,
    usage_category String,
    occupancy_type String,
    occupancy_date Date,

    -- Area Info
    constructed_area Decimal(18, 2),
    carpet_area Decimal(18, 2),

    -- Rate Info
    arv Decimal(18, 2),

    -- Status
    active Bool DEFAULT true,

    -- Timestamps (from parent property)
    created_time DateTime64(3),
    last_modified_time DateTime64(3),

    -- Version
    version UInt64 DEFAULT 1,

    -- Collapsing sign
    sign Int8
)
ENGINE = CollapsingMergeTree(sign)
PARTITION BY toYYYYMM(last_modified_time)
ORDER BY (tenant_id, property_id, unit_id)
SETTINGS index_granularity = 8192;

-- Owner Table (flattened from property.owners array)
-- Primary Key: (tenant_id, property_id, owner_uuid)
CREATE TABLE IF NOT EXISTS property_tax.owner_ch
(
    -- Primary Key Columns
    tenant_id String,
    property_id String,
    owner_uuid String,

    -- Owner Details
    owner_type String,
    name String,
    mobile_number String,
    email_id String,
    gender String,
    father_or_husband_name String,
    relationship String,

    -- Identification
    id_type String,
    id_number String,

    -- Share Info
    ownership_percentage Decimal(5, 2),
    is_primary_owner Bool DEFAULT false,

    -- Status
    status String,
    active Bool DEFAULT true,

    -- Institution details (if owner_type = 'INSTITUTIONAL')
    institution_name String,
    institution_type String,
    institution_designation String,

    -- Timestamps
    created_time DateTime64(3),
    last_modified_time DateTime64(3),

    -- Version
    version UInt64 DEFAULT 1,

    -- Collapsing sign
    sign Int8
)
ENGINE = CollapsingMergeTree(sign)
PARTITION BY toYYYYMM(last_modified_time)
ORDER BY (tenant_id, property_id, owner_uuid)
SETTINGS index_granularity = 8192;

-- Address Table
-- Primary Key: (tenant_id, property_id)
CREATE TABLE IF NOT EXISTS property_tax.address_ch
(
    -- Primary Key Columns
    tenant_id String,
    property_id String,

    -- Address Details
    door_no String,
    building_name String,
    street String,
    landmark String,
    city String,
    pincode String,

    -- Geo coordinates
    latitude Decimal(10, 8),
    longitude Decimal(11, 8),

    -- Locality Info
    locality_code String,
    locality_name String,

    -- Timestamps
    created_time DateTime64(3),
    last_modified_time DateTime64(3),

    -- Version
    version UInt64 DEFAULT 1,

    -- Collapsing sign
    sign Int8
)
ENGINE = CollapsingMergeTree(sign)
PARTITION BY toYYYYMM(last_modified_time)
ORDER BY (tenant_id, property_id)
SETTINGS index_granularity = 8192;

-- Demand Table
-- Primary Key: (tenant_id, demand_id)
CREATE TABLE IF NOT EXISTS property_tax.demand_ch
(
    -- Primary Key Columns
    tenant_id String,
    demand_id String,

    -- Reference to Property
    property_id String,
    consumer_code String,

    -- Demand Info
    business_service String,
    tax_period_from Date,
    tax_period_to Date,
    bill_expiry_time DateTime64(3),

    -- Financial Year
    financial_year String,

    -- Status
    status String,
    is_payment_completed Bool DEFAULT false,

    -- Amounts
    minimum_amount_payable Decimal(18, 2),

    -- Payer Info
    payer_name String,
    payer_mobile String,
    payer_email String,

    -- Timestamps
    created_time DateTime64(3),
    last_modified_time DateTime64(3),

    -- Audit
    created_by String,
    last_modified_by String,

    -- Version
    version UInt64 DEFAULT 1,

    -- Collapsing sign
    sign Int8
)
ENGINE = CollapsingMergeTree(sign)
PARTITION BY toYYYYMM(last_modified_time)
ORDER BY (tenant_id, demand_id)
SETTINGS index_granularity = 8192;

-- Demand Detail Table (flattened from demand.demandDetails array)
-- Primary Key: (tenant_id, demand_id, tax_head_code)
CREATE TABLE IF NOT EXISTS property_tax.demand_detail_ch
(
    -- Primary Key Columns
    tenant_id String,
    demand_id String,
    tax_head_code String,

    -- Reference to Property
    property_id String,

    -- Tax Head Info
    tax_head_master_id String,
    tax_head_category String,

    -- Amounts
    tax_amount Decimal(18, 2),
    collection_amount Decimal(18, 2),

    -- Period
    tax_period_from Date,
    tax_period_to Date,

    -- Financial Year
    financial_year String,

    -- Timestamps
    created_time DateTime64(3),
    last_modified_time DateTime64(3),

    -- Version
    version UInt64 DEFAULT 1,

    -- Collapsing sign
    sign Int8
)
ENGINE = CollapsingMergeTree(sign)
PARTITION BY toYYYYMM(last_modified_time)
ORDER BY (tenant_id, demand_id, tax_head_code)
SETTINGS index_granularity = 8192;

-- Processing State Table (tracks Airflow processing state)
CREATE TABLE IF NOT EXISTS property_tax.processing_state
(
    entity_type String,
    last_processed_time DateTime64(3),
    last_processed_event_id UUID,
    batch_id String,
    records_processed UInt64,
    processing_time DateTime64(3) DEFAULT now64(3)
)
ENGINE = ReplacingMergeTree(processing_time)
ORDER BY (entity_type)
SETTINGS index_granularity = 8192;
