-- Initialize PostgreSQL tables for the FYP Data Warehouse

CREATE TABLE IF NOT EXISTS clean_data (
    id SERIAL PRIMARY KEY,
    record_key VARCHAR(50),          -- stable per-row identity, e.g. 'retail_ii:17'
    invoice VARCHAR(50),
    stockcode VARCHAR(50),
    description TEXT,
    quantity INTEGER,
    invoicedate TIMESTAMP,
    price NUMERIC(10, 2),
    customer_id VARCHAR(50),
    country VARCHAR(100),
    is_auto_resolved BOOLEAN DEFAULT FALSE,
    resolved_at TIMESTAMP
);

-- Prevents the same source row from being loaded twice
CREATE UNIQUE INDEX IF NOT EXISTS clean_data_record_key_uq ON clean_data (record_key);

CREATE TABLE IF NOT EXISTS audit_log (
    id SERIAL PRIMARY KEY,
    record_id VARCHAR(50),
    fault_trace TEXT,
    function_selected VARCHAR(100),
    parameters JSONB,
    passed_validation BOOLEAN,
    attempt_number INTEGER,
    created_at TIMESTAMP DEFAULT CURRENT_TIMESTAMP,
    target_column VARCHAR(100),   -- column the agent chose to repair (added 12 Nov 2026)
    reasoning TEXT                -- the agent's own explanation of its decision (added 12 Nov 2026)
);
