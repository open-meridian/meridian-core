-- The ownership record (spec M2 2.1-2.4; v32.1): who owns what, kept once,
-- in the conductor's database. Its tables sit in the configuration store's
-- own schema, prefixed `ownership_` (the spec's `ownership` schema, a
-- candidate name, would collide where two deployments or two tests share a
-- database by schema). They are not the configuration store's changes and
-- are not captured in its log: `ownership_change` is the record's own feed.
--
-- This migration adds the rows a raise of the generation reads and writes,
-- and the one function that raises it. Nothing takes a seat or a shard
-- through them yet; the seed from today's heads is a later migration.

-- One row: the restore generation (M2 3.1: 32 bits, 0 means absent and is
-- never minted), and the newest restore's generation and ID, set only by a
-- restore's raise (the restore orchestrator 5.1).
CREATE TABLE ownership_generation (
    only_row                boolean PRIMARY KEY DEFAULT true CHECK (only_row),
    generation              integer NOT NULL CHECK (generation >= 1),
    last_restore_generation integer CHECK (last_restore_generation >= 1),
    last_restore_id         text,
    CHECK ((last_restore_generation IS NULL) = (last_restore_id IS NULL))
);
INSERT INTO ownership_generation (generation) VALUES (1);

-- One sequence mints every epoch, deployment-wide (M2 2.3). Never reused,
-- never cycled; gaps are allowed. Kept within bigint's signed range.
-- The rule every mint keeps: every nextval('ownership_epoch') locks
-- ownership_generation first (its row FOR SHARE or FOR UPDATE, held to the
-- commit). A seat seed reads the sequence and sets it under that row FOR
-- UPDATE (0039); a mint that did not hold it could fall between the two
-- and be set back below. The configuration store's tests read every
-- function that mints and hold it to this.
CREATE SEQUENCE ownership_epoch AS bigint MINVALUE 1 START 1 NO CYCLE;

-- Per (store, writer group), and per single-writer component (group 0).
-- No holder: the seat is free. Epoch 0: never taken.
CREATE TABLE ownership_seat (
    store        text    NOT NULL,
    writer_group integer NOT NULL CHECK (writer_group >= 0),
    holder       text,
    epoch        bigint  NOT NULL DEFAULT 0 CHECK (epoch >= 0),
    taken_at     timestamptz,
    why          text,
    PRIMARY KEY (store, writer_group),
    CHECK (holder IS NULL OR epoch >= 1)
);

-- Per (instance, shard).
CREATE TABLE ownership_shard (
    instance text    NOT NULL,
    shard    integer NOT NULL CHECK (shard >= 0),
    holder   text,
    epoch    bigint  NOT NULL DEFAULT 0 CHECK (epoch >= 0),
    taken_at timestamptz,
    why      text,
    PRIMARY KEY (instance, shard),
    CHECK (holder IS NULL OR epoch >= 1)
);

-- The record of each change of the record, one per transaction
-- (decisions/031), numbered by the record's commit sequence: taken from the
-- head row in the change's own transaction, so a rollback takes it back and
-- the feed has no holes, in commit order (decision 10).
CREATE TABLE ownership_change_head (
    only_row      boolean PRIMARY KEY DEFAULT true CHECK (only_row),
    last_sequence bigint  NOT NULL DEFAULT 0 CHECK (last_sequence >= 0)
);
INSERT INTO ownership_change_head DEFAULT VALUES;

CREATE TABLE ownership_change (
    sequence   bigint      PRIMARY KEY CHECK (sequence >= 1),
    -- The database's clock, as a seat's `taken_at` is.
    at         timestamptz NOT NULL,
    what       text        NOT NULL,
    was        text,
    became     text        NOT NULL,
    -- The login that made it: the caller, not the function's owner.
    who        text        NOT NULL,
    cause      text        NOT NULL,
    restore_id text
);

-- Kept as written, as every record of the store is (0030).
CREATE TRIGGER config_append_only BEFORE UPDATE OR DELETE ON ownership_change
    FOR EACH ROW EXECUTE FUNCTION config_append_only();
CREATE TRIGGER config_append_only_truncate BEFORE TRUNCATE ON ownership_change
    FOR EACH STATEMENT EXECUTE FUNCTION config_append_only();

-- The one raise function (the restore orchestrator 5.1; M2 3.2, 4.7 steps 2
-- and 3, 6.4). The restore and a member finding the control database on a
-- new timeline both call it; only the cause differs. The caller has written
-- g' to the generation floor outside the databases first (5.2, 5.3) and
-- passes it as `floor`; the function writes g' = floor, so "the floor at or
-- above the value written" holds by construction. The caller passes too the
-- generation it read (`expected`), and the raise is one compare-and-set
-- against it (M2 6.4): where the row has moved since, another raise got
-- there first and this one is refused, so two raisers that read one
-- generation raise it once. In one transaction it sets the generation,
-- clears every seat and shard of its holder, and writes one change row
-- naming the cause. It writes nothing else.
--
-- SECURITY DEFINER, so a caller needs EXECUTE and no table grant; its
-- search path is pinned to this schema, pg_temp last, so no caller's object
-- stands in for the record's. Known gap (review-b1-pr1 F1): on a provisioned
-- install every component's login still holds the serving role's table
-- rights and EXECUTE on every function (grant_serving), so the REVOKE below
-- does not yet hold; narrowed by the contract-32 rights row.
DO $do$
BEGIN
    EXECUTE
        'CREATE FUNCTION ownership_raise_generation(cause text, restore_id text, expected bigint,
                                                    floor bigint)
         RETURNS integer
         LANGUAGE plpgsql
         SECURITY DEFINER
         SET search_path = ' || quote_ident(current_schema()) || ', pg_temp
         AS ' || quote_literal($body$
#variable_conflict use_variable
DECLARE
    held    integer;
    numbered bigint;
BEGIN
    IF cause = 'restore' THEN
        IF restore_id IS NULL OR restore_id = '' THEN
            RAISE EXCEPTION 'generation raise refused: a restore''s raise names its restore';
        END IF;
    ELSIF cause = 'control-timeline' THEN
        IF restore_id IS NOT NULL THEN
            RAISE EXCEPTION 'generation raise refused: a raise for a new control timeline names no restore (given %)',
                restore_id;
        END IF;
    ELSE
        RAISE EXCEPTION 'generation raise refused: % is not a cause of a raise (restore, control-timeline)',
            coalesce(cause, 'no cause');
    END IF;
    IF floor IS NULL OR floor < 1 THEN
        RAISE EXCEPTION 'generation raise refused: generation %: 0 means absent and is never minted',
            coalesce(floor::text, 'none');
    END IF;
    IF floor > 2147483647 THEN
        RAISE EXCEPTION 'generation raise refused: generation % is past the ceiling 2147483647; a generation never wraps',
            floor;
    END IF;

    SELECT g.generation INTO STRICT held FROM ownership_generation g FOR UPDATE;
    IF expected IS NULL OR expected <> held THEN
        RAISE EXCEPTION 'generation raise refused: the record''s generation is % now, not the % this raise read; another raise moved it',
            held, coalesce(expected::text, 'none');
    END IF;
    IF floor <= held THEN
        RAISE EXCEPTION 'generation raise refused: generation % is not above the record''s generation %',
            floor, held;
    END IF;

    UPDATE ownership_generation g
       SET generation = floor,
           last_restore_generation = CASE WHEN cause = 'restore' THEN floor::integer
                                          ELSE g.last_restore_generation END,
           last_restore_id = CASE WHEN cause = 'restore' THEN restore_id
                                  ELSE g.last_restore_id END
     WHERE g.generation = held;

    UPDATE ownership_seat s SET holder = NULL, taken_at = NULL WHERE s.holder IS NOT NULL;
    UPDATE ownership_shard s SET holder = NULL, taken_at = NULL WHERE s.holder IS NOT NULL;

    UPDATE ownership_change_head h SET last_sequence = h.last_sequence + 1
     RETURNING h.last_sequence INTO STRICT numbered;
    INSERT INTO ownership_change (sequence, at, what, was, became, who, cause, restore_id)
    VALUES (numbered, clock_timestamp(), 'generation', held::text, floor::text, session_user,
            cause, restore_id);

    RETURN floor::integer;
END
$body$);
END
$do$;

REVOKE ALL ON FUNCTION ownership_raise_generation(text, text, bigint, bigint) FROM PUBLIC;
