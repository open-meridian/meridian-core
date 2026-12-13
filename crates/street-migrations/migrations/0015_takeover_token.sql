-- Each takeover is a token's, not an epoch's (spec M2 3.1, 2.4, 6.4;
-- review-b1-pr2 A-F1): after a raise of the generation, the record can
-- answer an epoch again at the next generation, and each raise keeps its
-- own row. A row written before this has generation 0.
ALTER TABLE street_writer_took_over
    ADD COLUMN generation integer NOT NULL DEFAULT 0 CHECK (generation >= 0),
    DROP CONSTRAINT street_writer_took_over_pkey,
    ADD CONSTRAINT street_writer_took_over_pkey PRIMARY KEY (generation, epoch);
