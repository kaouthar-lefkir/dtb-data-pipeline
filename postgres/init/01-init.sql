-- Enable TimescaleDB extension
CREATE EXTENSION IF NOT EXISTS timescaledb;

-- Sensor readings table
CREATE TABLE sensor_readings (
    id SERIAL,
    timestamp TIMESTAMPTZ NOT NULL,
    device_id VARCHAR(50) NOT NULL,
    sensor_type VARCHAR(50) NOT NULL,
    sensor_name VARCHAR(100) NOT NULL,
    value DOUBLE PRECISION NOT NULL,
    unit VARCHAR(20),
    message_num INTEGER,
    PRIMARY KEY (timestamp, device_id, sensor_type)
);

-- Convert to hypertable for time-series optimization
SELECT create_hypertable('sensor_readings', 'timestamp');

-- Devices metadata table
CREATE TABLE devices (
    device_id VARCHAR(50) PRIMARY KEY,
    device_name VARCHAR(100),
    location VARCHAR(200),
    deployment_zone VARCHAR(100),
    last_seen TIMESTAMPTZ,
    status VARCHAR(20) DEFAULT 'active'
);

-- Sensor types metadata
CREATE TABLE sensor_types (
    sensor_type VARCHAR(50) PRIMARY KEY,
    display_name VARCHAR(100),
    unit VARCHAR(20),
    min_value DOUBLE PRECISION,
    max_value DOUBLE PRECISION,
    description TEXT
);

-- Insert sensor type metadata
INSERT INTO sensor_types (sensor_type, display_name, unit, min_value, max_value, description) VALUES
    ('temperature', 'Temperature', '°C', -40, 85, 'Ambient temperature'),
    ('humidity', 'Humidity', '%', 0, 100, 'Relative humidity'),
    ('pm25', 'PM2.5', 'μg/m³', 0, 500, 'Particulate matter 2.5 micrometers'),
    ('pm10', 'PM10', 'μg/m³', 0, 500, 'Particulate matter 10 micrometers'),
    ('ozone', 'Ozone', 'ppb', 0, 500, 'Ozone concentration'),
    ('co2', 'CO2', 'ppm', 400, 5000, 'Carbon dioxide concentration'),
    ('ch2o', 'Formaldehyde', 'mg/m³', 0, 10, 'Formaldehyde concentration'),
    ('tvoc', 'TVOC', 'mg/m³', 0, 60, 'Total volatile organic compounds'),
    ('pressure', 'Barometric Pressure', 'hPa', 900, 1100, 'Atmospheric pressure');

-- Indexes for common queries
CREATE INDEX idx_sensor_readings_device_time ON sensor_readings (device_id, timestamp DESC);
CREATE INDEX idx_sensor_readings_type_time ON sensor_readings (sensor_type, timestamp DESC);

-- Enable compression for older data
ALTER TABLE sensor_readings SET (
    timescaledb.compress,
    timescaledb.compress_segmentby = 'device_id, sensor_type'
);

-- Compress data older than 7 days
SELECT add_compression_policy('sensor_readings', INTERVAL '7 days');