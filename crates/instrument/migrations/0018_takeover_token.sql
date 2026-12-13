-- Each takeover is a token's, not an epoch's (spec M2 3.1, 2.4, 6.4;
-- review-b1-pr2 A-F1): after a raise of the generation, the record can
-- answer an epoch again at the next generation, and each raise keeps its
-- own row. A row written before this has generation 0. Applied on every
-- migrate, as each of this store's files is: changes nothing a second time.
ALTER TABLE instrument_writer_took_over
    ADD COLUMN IF NOT EXISTS generation integer NOT NULL DEFAULT 0 CHECK (generation >= 0);
DO $key$ BEGIN
    IF NOT EXISTS (SELECT 1 FROM pg_constraint
                    WHERE conrelid = 'instrument_writer_took_over'::regclass
                      AND contype = 'p' AND cardinality(conkey) = 2) THEN
        ALTER TABLE instrument_writer_took_over
            DROP CONSTRAINT instrument_writer_took_over_pkey,
            ADD CONSTRAINT instrument_writer_took_over_pkey PRIMARY KEY (generation, epoch);
    END IF;
END $key$;
