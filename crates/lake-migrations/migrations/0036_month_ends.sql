-- A month's table ends where the next month begins, in UTC. Migration 23's
-- lake_make_month adds an interval of a month to the month's first instant,
-- which Postgres reckons in the session's zone, where that instant can be the
-- evening before: made from a session in New York, October 2026 ended a day
-- early, March three days, and November an hour into December. A row of the
-- days left out was refused, and so was every row of December, whose table
-- would overlap November's. No row was lost or put in another month: a row's
-- month is made, or its write refused.
--
-- The function's own sessions reckon in UTC from here.
ALTER FUNCTION lake_make_month(text, text) SET TimeZone TO 'UTC';

-- Each month made wrong is detached and attached again to its own end, in
-- this transaction, its table, rows and indexes kept. One that is right is
-- read from the catalog and no more.
--
-- Mending one holds ACCESS EXCLUSIVE on it and on its range's table until
-- this migration commits: reads and writes of that range wait. Attaching
-- reads the month's table through once, to hold each row to the bounds, so
-- the wait is as long as reading the wrong months of every range. A row past
-- the right end would refuse the migration, naming the table; none can be
-- there (above).
DO $$
DECLARE
    m record;
    ends numeric;
    upper_bound text;
BEGIN
    FOR m IN
        SELECT r.oid::regclass AS of_range, c.oid::regclass AS month_table,
               pg_get_expr(c.relpartbound, c.oid) AS bound,
               substr(right(c.relname, 6), 1, 4)::int AS y, right(c.relname, 2)::int AS mon
          FROM pg_inherits ri
          JOIN pg_class r ON r.oid = ri.inhrelid
          JOIN pg_inherits ci ON ci.inhparent = r.oid
          JOIN pg_class c ON c.oid = ci.inhrelid
         WHERE ri.inhparent = 'lake_row'::regclass
           AND c.relname ~ '^lake_row_[0-9a-f]{16}_[0-9]{6}$'
         ORDER BY c.relname
    LOOP
        ends := extract(epoch FROM make_timestamptz(m.y + m.mon / 12, m.mon % 12 + 1, 1, 0, 0, 0, 'UTC'))
                * 1000000000;
        upper_bound := CASE WHEN ends > 9223372036854775807 THEN 'MAXVALUE'
                            ELSE quote_literal(ends::bigint::text) END;
        CONTINUE WHEN m.bound LIKE '% TO (' || upper_bound || ')';
        EXECUTE format('ALTER TABLE %s DETACH PARTITION %s', m.of_range, m.month_table);
        EXECUTE format('ALTER TABLE %s ATTACH PARTITION %s %s', m.of_range, m.month_table,
                       regexp_replace(m.bound, ' TO \(.*\)$', ' TO (' || upper_bound || ')'));
    END LOOP;
END
$$;
