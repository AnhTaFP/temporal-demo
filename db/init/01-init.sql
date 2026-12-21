-- Runs once, when the Postgres volume is first created.
--
-- One Postgres container hosts:
--   * the Temporal server's databases (created by the temporal-schema job)
--   * a "foodpanda" database with one schema per service. Each service logs in
--     with its own role that can only use its own schema, so services cannot
--     read or write each other's tables.
--
-- The passwords below are throwaway values for a local demo only.

CREATE ROLE temporal LOGIN PASSWORD 'temporal' CREATEDB;

CREATE ROLE order_svc    LOGIN PASSWORD 'order_svc';
CREATE ROLE payment_svc  LOGIN PASSWORD 'payment_svc';
CREATE ROLE delivery_svc LOGIN PASSWORD 'delivery_svc';
CREATE ROLE billing_svc  LOGIN PASSWORD 'billing_svc';

CREATE DATABASE foodpanda;
REVOKE ALL ON DATABASE foodpanda FROM PUBLIC;
GRANT CONNECT ON DATABASE foodpanda TO order_svc, payment_svc, delivery_svc, billing_svc;

\connect foodpanda

REVOKE ALL ON SCHEMA public FROM PUBLIC;

-- ---------------------------------------------------------------- orders
CREATE SCHEMA orders AUTHORIZATION order_svc;
ALTER ROLE order_svc SET search_path = orders;

CREATE TABLE orders.orders (
    order_id      TEXT PRIMARY KEY,
    customer_ref  TEXT        NOT NULL,
    restaurant_id TEXT        NOT NULL,
    items         JSONB       NOT NULL,
    amount_minor  BIGINT      NOT NULL CHECK (amount_minor >= 0),
    currency      CHAR(3)     NOT NULL,
    status        TEXT        NOT NULL,
    created_at    TIMESTAMPTZ NOT NULL DEFAULT now(),
    updated_at    TIMESTAMPTZ NOT NULL DEFAULT now()
);

CREATE TABLE orders.status_history (
    id         BIGSERIAL PRIMARY KEY,
    order_id   TEXT        NOT NULL REFERENCES orders.orders (order_id),
    status     TEXT        NOT NULL,
    reason     TEXT,
    created_at TIMESTAMPTZ NOT NULL DEFAULT now()
);
CREATE INDEX ON orders.status_history (order_id, id);

-- -------------------------------------------------------------- payments
CREATE SCHEMA payments AUTHORIZATION payment_svc;
ALTER ROLE payment_svc SET search_path = payments;

-- One row per order. status: AUTHORIZED | DECLINED | CAPTURED | REFUNDED
CREATE TABLE payments.authorizations (
    authorization_id TEXT PRIMARY KEY,
    order_id         TEXT        NOT NULL UNIQUE,
    customer_ref     TEXT        NOT NULL,
    amount_minor     BIGINT      NOT NULL CHECK (amount_minor >= 0),
    currency         CHAR(3)     NOT NULL,
    status           TEXT        NOT NULL,
    decline_reason   TEXT,
    created_at       TIMESTAMPTZ NOT NULL DEFAULT now(),
    updated_at       TIMESTAMPTZ NOT NULL DEFAULT now()
);

CREATE TABLE payments.refunds (
    refund_id        TEXT PRIMARY KEY,
    order_id         TEXT        NOT NULL UNIQUE,
    authorization_id TEXT        NOT NULL REFERENCES payments.authorizations (authorization_id),
    amount_minor     BIGINT      NOT NULL,
    currency         CHAR(3)     NOT NULL,
    reason           TEXT        NOT NULL,
    created_at       TIMESTAMPTZ NOT NULL DEFAULT now()
);

-- Every call to the (simulated) payment gateway, including failed attempts.
-- Handy for showing that retries really happened.
CREATE TABLE payments.gateway_attempts (
    id         BIGSERIAL PRIMARY KEY,
    order_id   TEXT        NOT NULL,
    operation  TEXT        NOT NULL,
    attempt    INT         NOT NULL,
    outcome    TEXT        NOT NULL,
    created_at TIMESTAMPTZ NOT NULL DEFAULT now()
);

-- -------------------------------------------------------------- delivery
CREATE SCHEMA delivery AUTHORIZATION delivery_svc;
ALTER ROLE delivery_svc SET search_path = delivery;

-- status: SEARCHING | ASSIGNED | DELIVERED | CANCELLED
CREATE TABLE delivery.deliveries (
    order_id      TEXT PRIMARY KEY,
    restaurant_id TEXT        NOT NULL,
    status        TEXT        NOT NULL,
    rider_id      TEXT,
    cancel_reason TEXT,
    requested_at  TIMESTAMPTZ NOT NULL DEFAULT now(),
    assigned_at   TIMESTAMPTZ,
    delivered_at  TIMESTAMPTZ,
    cancelled_at  TIMESTAMPTZ
);

-- --------------------------------------------------------------- billing
CREATE SCHEMA billing AUTHORIZATION billing_svc;
ALTER ROLE billing_svc SET search_path = billing;

CREATE TABLE billing.invoices (
    invoice_id     TEXT PRIMARY KEY,
    order_id       TEXT        NOT NULL UNIQUE,
    customer_ref   TEXT        NOT NULL,
    lines          JSONB       NOT NULL,
    subtotal_minor BIGINT      NOT NULL,
    delivery_minor BIGINT      NOT NULL,
    total_minor    BIGINT      NOT NULL,
    currency       CHAR(3)     NOT NULL,
    issued_at      TIMESTAMPTZ NOT NULL DEFAULT now()
);

-- party_type: RESTAURANT | RIDER | PLATFORM
CREATE TABLE billing.payouts (
    order_id     TEXT        NOT NULL,
    party_type   TEXT        NOT NULL,
    party_id     TEXT        NOT NULL,
    amount_minor BIGINT      NOT NULL,
    currency     CHAR(3)     NOT NULL,
    created_at   TIMESTAMPTZ NOT NULL DEFAULT now(),
    PRIMARY KEY (order_id, party_type)
);

-- Tables were created by the superuser, so hand ownership to each service.
ALTER TABLE orders.orders               OWNER TO order_svc;
ALTER TABLE orders.status_history       OWNER TO order_svc;
ALTER SEQUENCE orders.status_history_id_seq OWNER TO order_svc;
ALTER TABLE payments.authorizations     OWNER TO payment_svc;
ALTER TABLE payments.refunds            OWNER TO payment_svc;
ALTER TABLE payments.gateway_attempts   OWNER TO payment_svc;
ALTER SEQUENCE payments.gateway_attempts_id_seq OWNER TO payment_svc;
ALTER TABLE delivery.deliveries         OWNER TO delivery_svc;
ALTER TABLE billing.invoices            OWNER TO billing_svc;
ALTER TABLE billing.payouts             OWNER TO billing_svc;
