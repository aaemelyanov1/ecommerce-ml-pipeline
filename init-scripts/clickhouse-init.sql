CREATE TABLE IF NOT EXISTS orders (
    invoice_no String,
    stock_code String,
    description String,
    quantity UInt32,
    invoice_date DateTime,
    unit_price Float64,
    customer_id UInt32,
    country String,
    revenue Float64,
    hour UInt8,
    day_of_week UInt8
) ENGINE = MergeTree()
ORDER BY invoice_date;

CREATE TABLE IF NOT EXISTS model_coeffs (
    train_time DateTime,
    intercept Float64,
    slope_quantity Float64,
    slope_hour Float64,
    slope_day_of_week Float64
) ENGINE = MergeTree()
ORDER BY train_time;

CREATE TABLE IF NOT EXISTS model_metrics (
    train_time DateTime,
    rmse Float64
) ENGINE = MergeTree()
ORDER BY train_time;