CREATE TABLE payment_windows (
    run          text           NOT NULL,
    window_start timestamptz    NOT NULL,
    category     text           NOT NULL,
    payments     bigint         NOT NULL,
    amount       numeric(14, 2) NOT NULL,
    batch_id     bigint         NOT NULL,
    PRIMARY KEY (run, window_start, category)
);
