//! A store as it stood, put back: what a failover to a copy that had not
//! received the last commits leaves of it.

/// What a store that failed over has its token made good on, for a test.
pub const ANOTHER: &str = "another/00000001";

/// Every table of the store at `url` as it stood when kept.
pub struct Kept {
    url: String,
    /// Each table, with the columns a row is written in.
    tables: Vec<(String, String)>,
}

impl Kept {
    pub fn of(url: &str) -> Self {
        let mut admin = reached(url);
        let tables = admin.query(
            "SELECT c.relname::text, string_agg(quote_ident(a.attname), ', ' ORDER BY a.attnum)
               FROM pg_class c JOIN pg_attribute a ON a.attrelid = c.oid
              WHERE c.relnamespace = current_schema()::regnamespace
                AND c.relkind IN ('r', 'p') AND NOT c.relispartition
                AND a.attnum > 0 AND NOT a.attisdropped AND a.attgenerated = ''
              GROUP BY 1",
            &[],
        );
        let tables = tables.expect("the store's tables are listed");
        let tables: Vec<(String, String)> = (tables.iter())
            .map(|row| (row.get(0), row.get(1)))
            .collect();
        for (table, columns) in &tables {
            let keep = format!("CREATE TABLE kept_{table} AS SELECT {columns} FROM {table}");
            admin.batch_execute(&keep).expect("a table is kept");
        }
        Self {
            url: url.to_string(),
            tables,
        }
    }

    /// Everything written since is gone, and `head`'s control row is one
    /// made good on [`ANOTHER`] database.
    pub fn failed_over(self, head: &str) {
        // One message, so one transaction, on a session of its own.
        let mut back = String::from("SET session_replication_role = replica;");
        for (table, columns) in &self.tables {
            back += &format!(
                "DELETE FROM {table};
                 INSERT INTO {table} ({columns}) OVERRIDING SYSTEM VALUE
                 SELECT {columns} FROM kept_{table}; DROP TABLE kept_{table};"
            );
        }
        back += &format!(
            "UPDATE {head} SET database_identity = '{ANOTHER}' WHERE partition = 'control'"
        );
        (reached(&self.url).batch_execute(&back)).expect("the store is as it was kept");
    }
}

fn reached(url: &str) -> postgres::Client {
    postgres::Client::connect(url, postgres::NoTls).expect("the test database answers")
}
