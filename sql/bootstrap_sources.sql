-- Run in the database configured as REDSHIFT_DATABASE (default: dev).
-- Change the schema here too if overriding REDSHIFT_SOURCE_SCHEMA.
-- IF NOT EXISTS preserves existing data; it does not repair an incompatible table.
create schema if not exists int_assets_correlation;

create table if not exists int_assets_correlation.int_assets (
    assets_key varchar(32) not null,
    price_date date not null,
    ticker_symbol varchar(16) not null,
    close_price decimal(18, 6),
    processed_at timestamp
);

create table if not exists int_assets_correlation.int_forex (
    forex_key varchar(32) not null,
    forex_date date not null,
    base_currency varchar(3) not null,
    target_currency varchar(3) not null,
    exchange_rate decimal(18, 6),
    processed_at timestamp
);
