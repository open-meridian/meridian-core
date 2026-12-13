//! A single install's job and records in Postgres (v32 item 20; migration
//! 37): the row and its began record in one commit, the failed record and
//! the row marked failed in one commit, a found-installed record and the
//! row's clearing in one commit. Both tables are captured in the change
//! log, so a writer whose epoch has passed commits neither.

use prost::Message;

use super::{unavailable, PostgresStore};
use crate::install_jobs::{
    InstallJobs, PluginInstallChange, PluginInstallChangeKind, PluginInstallJob,
};
use crate::store::{Author, Result};

fn insert_change(tx: &mut postgres::Transaction<'_>, change: &PluginInstallChange) -> Result<()> {
    tx.execute(
        "INSERT INTO config_plugin_install_change
                (kind, listing, version, registry, pack, changed_by, through_delegation,
                 client_name, prepared_call_id, note, reason, changed_at_ns)
         VALUES ($1, $2, $3, $4, $5, $6, $7, $8, $9, $10, $11, $12)",
        &[
            &change.kind.name(),
            &change.listing,
            &change.version,
            &change.registry,
            &change.pack,
            &change.by.by,
            &change.by.delegation,
            &change.by.client,
            &change.by.prepared_call_id,
            &change.by.note,
            &change.reason,
            &change.at_ns,
        ],
    )
    .map_err(unavailable)?;
    Ok(())
}

impl InstallJobs for PostgresStore {
    fn begin_plugin_install(
        &self,
        job: &PluginInstallJob,
        began: &PluginInstallChange,
    ) -> Result<bool> {
        self.write_named(&mut *self.conn()?, |tx| {
            let written = tx
                .execute(
                    "INSERT INTO config_plugin_install_job
                            (listing, version, registry, pack, envelope, note, started_at_ns)
                     VALUES ($1, $2, $3, $4, $5, $6, $7)
                     ON CONFLICT (listing, version) DO UPDATE
                        SET registry = excluded.registry, pack = excluded.pack,
                            envelope = excluded.envelope, note = excluded.note,
                            started_at_ns = excluded.started_at_ns,
                            finished_at_ns = 0, reason = ''
                      WHERE config_plugin_install_job.finished_at_ns <> 0",
                    &[
                        &job.listing,
                        &job.version,
                        &job.registry,
                        &job.pack,
                        &job.envelope.encode_to_vec(),
                        &job.note,
                        &job.started_at_ns,
                    ],
                )
                .map_err(unavailable)?;
            if written == 0 {
                return Ok(false);
            }
            insert_change(tx, began)?;
            Ok(true)
        })
    }

    fn plugin_install_jobs(&self) -> Result<Vec<PluginInstallJob>> {
        self.conn()?
            .query(
                "SELECT listing, version, registry, pack, envelope, note, started_at_ns,
                        finished_at_ns, reason
                   FROM config_plugin_install_job ORDER BY started_at_ns, listing, version",
                &[],
            )
            .map_err(unavailable)?
            .iter()
            .map(|row| {
                let envelope: Vec<u8> = row.get(4);
                Ok(PluginInstallJob {
                    listing: row.get(0),
                    version: row.get(1),
                    registry: row.get(2),
                    pack: row.get(3),
                    envelope: meridian_domain::v1::Envelope::decode(&envelope[..])
                        .map_err(unavailable)?,
                    note: row.get(5),
                    started_at_ns: row.get(6),
                    finished_at_ns: row.get(7),
                    reason: row.get(8),
                })
            })
            .collect()
    }

    fn end_plugin_install(
        &self,
        listing: &str,
        version: &str,
        found: Option<&PluginInstallChange>,
    ) -> Result<()> {
        self.write_named(&mut *self.conn()?, |tx| {
            if let Some(found) = found {
                insert_change(tx, found)?;
            }
            tx.execute(
                "DELETE FROM config_plugin_install_job WHERE listing = $1 AND version = $2",
                &[&listing, &version],
            )
            .map_err(unavailable)
        })?;
        Ok(())
    }

    fn fail_plugin_install(&self, failed: &PluginInstallChange) -> Result<()> {
        self.write_named(&mut *self.conn()?, |tx| {
            insert_change(tx, failed)?;
            tx.execute(
                "UPDATE config_plugin_install_job SET finished_at_ns = $3, reason = $4
                  WHERE listing = $1 AND version = $2",
                &[
                    &failed.listing,
                    &failed.version,
                    &failed.at_ns,
                    &failed.reason,
                ],
            )
            .map_err(unavailable)
        })?;
        Ok(())
    }

    fn plugin_install_changes(&self, listing: &str) -> Result<Vec<PluginInstallChange>> {
        self.conn()?
            .query(
                "SELECT kind, listing, version, registry, pack, changed_by, through_delegation,
                        client_name, prepared_call_id, note, reason, changed_at_ns
                   FROM config_plugin_install_change
                  WHERE $1 = '' OR listing = $1
                  ORDER BY change_id",
                &[&listing],
            )
            .map_err(unavailable)?
            .iter()
            .map(|row| {
                let kind: String = row.get(0);
                Ok(PluginInstallChange {
                    kind: PluginInstallChangeKind::named(&kind).ok_or_else(|| {
                        crate::store::StoreError::Unavailable(format!(
                            "an install record of kind {kind:?}, which this release does not know"
                        ))
                    })?,
                    listing: row.get(1),
                    version: row.get(2),
                    registry: row.get(3),
                    pack: row.get(4),
                    by: Author {
                        by: row.get(5),
                        delegation: row.get(6),
                        client: row.get(7),
                        prepared_call_id: row.get(8),
                        note: row.get(9),
                    },
                    reason: row.get(10),
                    at_ns: row.get(11),
                })
            })
            .collect()
    }
}
