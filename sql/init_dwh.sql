CREATE SCHEMA IF NOT EXISTS gold;

CREATE TABLE IF NOT EXISTS gold.dim_drugs (
    drug_id VARCHAR(64) PRIMARY KEY,
    brand_name VARCHAR(255),
    generic_name VARCHAR(255),
    manufacturer VARCHAR(255),
    route VARCHAR(100),
    updated_at TIMESTAMP DEFAULT CURRENT_TIMESTAMP
);

CREATE TABLE IF NOT EXISTS gold.fact_adverse_events (
    event_id VARCHAR(64) PRIMARY KEY,
    patient_hash_id VARCHAR(64) NOT NULL,
    drug_id VARCHAR(64) REFERENCES gold.dim_drugs(drug_id),
    reaction_term VARCHAR(255),
    is_serious BOOLEAN,
    heart_rate_avg INT,
    report_date DATE,
    processed_at TIMESTAMP DEFAULT CURRENT_TIMESTAMP
);