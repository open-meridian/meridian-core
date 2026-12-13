-- A key's scope is (account, sender, key) (M8 3.1, 3.2, 3.8; the expand,
-- N). `sender` is the verified sender an entry was acted for: a projection of
-- its cause's instance, `book` for the book's own acts, empty for an entry
-- kept before this migration until the backfill fills it. The digest does
-- not cover it; the scrub checks it against the cause.
ALTER TABLE book_entry ADD COLUMN IF NOT EXISTS sender text NOT NULL DEFAULT '';

-- The journal stays append-only (W9), with the two changes an entry takes:
-- its place in the chain, given once (0009), and its sender, filled once
-- where it was empty, nothing else of it touched. Every other update, every
-- delete and every truncate is refused as before. N+1 restores the refusal
-- of every sender change.
CREATE OR REPLACE FUNCTION book_entry_is_never_changed() RETURNS trigger
    LANGUAGE plpgsql AS $f$
BEGIN
    IF TG_OP = 'UPDATE' THEN
        IF OLD.digest IS NULL AND NEW.digest IS NOT NULL
           AND (to_jsonb(OLD) - 'previous_digest' - 'digest')
             = (to_jsonb(NEW) - 'previous_digest' - 'digest') THEN
            RETURN NEW;
        END IF;
        IF OLD.sender = '' AND NEW.sender <> ''
           AND (to_jsonb(OLD) - 'sender') = (to_jsonb(NEW) - 'sender') THEN
            RETURN NEW;
        END IF;
    END IF;
    RAISE EXCEPTION 'the book''s journal is append-only: an entry is never updated or deleted; a correction is a later entry (W9)';
END
$f$;

-- At most one entry per (account, sender, key) and per (account, sender,
-- message). An entry kept before this, its sender empty, stays unique as it
-- was until N+1 drops these two.
CREATE UNIQUE INDEX IF NOT EXISTS book_entry_sender_key
    ON book_entry (account_id, sender, idempotency_key) WHERE idempotency_key <> '';
CREATE UNIQUE INDEX IF NOT EXISTS book_entry_sender_message
    ON book_entry (account_id, sender, message_id) WHERE message_id <> '';
DROP INDEX IF EXISTS book_entry_idempotency_key;
CREATE UNIQUE INDEX IF NOT EXISTS book_entry_idempotency_key
    ON book_entry (account_id, idempotency_key) WHERE idempotency_key <> '' AND sender = '';
DROP INDEX IF EXISTS book_entry_message;
CREATE UNIQUE INDEX IF NOT EXISTS book_entry_message
    ON book_entry (message_id) WHERE message_id <> '' AND sender = '';
