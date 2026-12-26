//! A database whose schema is of a release before the ownership record
//! (M2): this release takes no upgrade from it. Its migrate refuses it by
//! name before it applies anything, in every container of the migrate; the
//! configuration database's, which runs first, among them.

/// How a store's database says its schema is of a release before the record.
#[derive(Debug, Clone, Copy)]
pub enum Before {
    /// A store that keeps a history: the last version such a release left,
    /// and this release's. One this release or a later one began says so
    /// ([`meridian_changes::begun`]), whatever version its migrate reached.
    Version {
        history: &'static str,
        last: i64,
        latest: i64,
    },
    /// A store that kept no version then: its `first` table is there, and
    /// `column` of `table`, which its first file since the record adds, is
    /// not. `latest` is this release's. `begun`, a table no such release
    /// made, is made before `first` by one since.
    Column {
        first: &'static str,
        table: &'static str,
        column: &'static str,
        begun: &'static str,
        latest: i64,
    },
}

impl Before {
    /// What `client`'s schema is, in words, where it is of a release before
    /// the record. None where it is of one since, or there is none at all.
    fn found(self, client: &mut postgres::Client) -> Result<Option<String>, postgres::Error> {
        match self {
            Self::Version {
                history,
                last,
                latest,
            } => {
                if !has(client, history, None)? {
                    return Ok(None);
                }
                let row = client.query_one(
                    &format!("SELECT max(version), min(version) FROM {history}"),
                    &[],
                )?;
                let (at, lowest): (Option<i64>, Option<i64>) = (row.get(0), row.get(1));
                let begun = lowest == Some(meridian_changes::begun::BEGUN);
                Ok(at.filter(|at| *at <= last && !begun).map(|at| {
                    format!("is at schema version {at}, and this release's is {latest}")
                }))
            }
            Self::Column {
                first,
                table,
                column,
                begun,
                latest,
            } => Ok(
                (has(client, first, None)?
                    && !has(client, table, Some(column))?
                    && !has(client, begun, None)?).then(|| {
                    format!("names no schema version, and has no {table}.{column}; this release's is {latest}")
                }),
            ),
        }
    }
}

/// Whether the current schema holds `table`, never a view of its name, and
/// `column` of it where one is named.
fn has(
    client: &mut postgres::Client,
    table: &str,
    column: Option<&str>,
) -> Result<bool, postgres::Error> {
    client
        .query_opt(
            "SELECT FROM information_schema.columns
               JOIN information_schema.tables USING (table_schema, table_name)
              WHERE table_schema = current_schema() AND table_name = $1
                AND table_type = 'BASE TABLE'
                AND ($2::text IS NULL OR column_name = $2) LIMIT 1",
            &[&table, &column],
        )
        .map(|row| row.is_some())
}

/// Refuse `what`, a store's database, at `url` where its schema is of a release
/// before the record: asked by its migrate before it applies anything, once
/// the database answers, under the migration's own bound. A database with
/// no schema is not refused.
pub fn refused(what: &str, url: &str, before: Before) -> Result<(), String> {
    let config = meridian_changes::database_config(url)
        .map_err(|failed| format!("{what}'s URL: {failed}"))?;
    let what = match config.get_dbname() {
        Some(name) => format!("{what} ({name})"),
        None => what.to_string(),
    };
    let tls = meridian_changes::tls::database_tls()
        .map_err(|failed| format!("{what}'s TLS: {failed}"))?;
    let brought = crate::brought_database();
    let found = crate::again_once_connected(
        &what,
        "the read of its schema's version",
        crate::migration_began(),
        crate::MIGRATION_WAITS_AT_MOST,
        crate::WAIT_AGAIN_AFTER,
        || crate::database_as_released(url, brought.as_ref()),
        || {
            before
                .found(&mut crate::floor::session(&what, &config, tls.clone())?)
                .map_err(|failed| {
                    format!(
                        "{what}'s schema could not be read: {}",
                        meridian_changes::serving::described(&failed)
                    )
                })
        },
    )?;
    match found {
        None => Ok(()),
        Some(found) => Err(format!(
            "{what} {found}: this release takes no upgrade from before the ownership record; \
             install it fresh. Nothing is applied to it"
        )),
    }
}
