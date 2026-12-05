-- Ids of the events already processed. The PRIMARY KEY makes a repeated insert fail,
-- which is how we detect a duplicate event.
CREATE TABLE processed_message (
                                   message_id   VARCHAR(100) NOT NULL PRIMARY KEY,
                                   processed_at TIMESTAMP    NOT NULL DEFAULT CURRENT_TIMESTAMP
);

-- Counters per month. "period" is 'yyyy-MM' of the vacation start date, e.g. '2027-01'.
-- (The name "period" avoids MySQL's reserved word YEAR_MONTH.)
CREATE TABLE monthly_metrics (
                                 period        CHAR(7) NOT NULL PRIMARY KEY,
                                 created       BIGINT  NOT NULL DEFAULT 0,
                                 approved      BIGINT  NOT NULL DEFAULT 0,
                                 rejected      BIGINT  NOT NULL DEFAULT 0,
                                 approved_days BIGINT  NOT NULL DEFAULT 0
);