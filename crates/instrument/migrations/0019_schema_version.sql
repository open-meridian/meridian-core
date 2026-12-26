-- The version of this store's schema, one row, so that a release before the
-- one that migrated it says so and stops, as the book, the lake and the
-- street store do (spec M2 2.5). Set by `migrate`, never lowered; a database
-- with no row is one this release's `migrate` has not finished. Applied on
-- every migrate, as each of this store's files is: changes nothing a second
-- time.
CREATE TABLE IF NOT EXISTS instrument_schema_version (
    one_row boolean PRIMARY KEY DEFAULT true CHECK (one_row),
    version integer NOT NULL CHECK (version > 0)
);
