-- One row per highlight message actually posted by other_highlights_bot (currently channel = 'telegram').
-- Read back by helper_functions.highlights_dedup() to avoid re-posting the same event on later days
-- (rolling growth windows, ATH streaks, task retries). `date` is the highlight date (highlights.date), not the send date.
CREATE TABLE IF NOT EXISTS public.highlights_sent_log (
    channel            varchar NOT NULL,
    date               date NOT NULL,
    origin_key         varchar NOT NULL,
    metric_key         varchar NOT NULL,
    type               varchar NOT NULL,
    metric_group       varchar NOT NULL,   -- dedup group, e.g. fees_profit (see HIGHLIGHT_METRIC_GROUPS)
    kind               varchar NOT NULL,   -- growth | ath | lifetime
    growth_pct_growth  double precision,
    sent_at            timestamptz NOT NULL DEFAULT now(),
    PRIMARY KEY (channel, date, origin_key, metric_key, type)
);
