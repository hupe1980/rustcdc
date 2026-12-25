//! One compare-and-swap of a table's metadata.

use std::collections::HashMap;
use std::sync::atomic::{AtomicBool, Ordering};

use iceberg::table::Table;
use iceberg::transaction::Transaction;
use iceberg::{
    Catalog, Error, ErrorKind, Namespace, NamespaceIdent, Result, TableCommit, TableCreation,
    TableIdent,
};

/// Why [`swap`] failed.
#[derive(Debug)]
pub(super) struct SwapError {
    pub(super) error: Error,
    /// The catalog certainly did not apply the update. Otherwise it may have, and a data file
    /// it adds may be referenced by a snapshot.
    pub(super) refused: bool,
}

/// Apply `transaction` to exactly `table`, the state the caller checked, or fail.
///
/// `Transaction::commit` alone reloads the table and, on a conflict, rebases onto whatever is
/// there now. That commits past a snapshot the caller never saw — this writer's own earlier
/// commit arriving late, or a second writer under its id.
pub(super) async fn swap(
    catalog: &dyn Catalog,
    table: &Table,
    transaction: Transaction,
) -> std::result::Result<Table, SwapError> {
    let once = Once {
        catalog,
        table,
        sent: AtomicBool::new(false),
        retryable: AtomicBool::new(false),
    };
    transaction.commit(&once).await.map_err(|error| SwapError {
        refused: !once.sent.load(Ordering::Relaxed) || certainly_refused(error.kind()),
        error: error.with_retryable(once.retryable.load(Ordering::Relaxed)),
    })
}

/// The kinds a catalog answers when it did not apply an update. Anything else — a 500, 502 or
/// 504 ("the commit state is unknown"), a transport error after the request left, an answer
/// that does not parse — may follow one it did.
fn certainly_refused(kind: ErrorKind) -> bool {
    matches!(
        kind,
        ErrorKind::CatalogCommitConflicts
            | ErrorKind::TableNotFound
            | ErrorKind::NamespaceNotFound
            | ErrorKind::PreconditionFailed
    )
}

/// The catalog `Transaction::commit` sees: its reload answers the checked table, and its first
/// failure is final.
#[derive(Debug)]
struct Once<'a> {
    catalog: &'a dyn Catalog,
    table: &'a Table,
    sent: AtomicBool,
    retryable: AtomicBool,
}

fn unused<T>() -> Result<T> {
    Err(Error::new(
        ErrorKind::FeatureUnsupported,
        "a single compare-and-swap only loads and updates its table",
    ))
}

#[async_trait::async_trait]
impl Catalog for Once<'_> {
    async fn load_table(&self, _table: &TableIdent) -> Result<Table> {
        Ok(self.table.clone())
    }

    async fn update_table(&self, commit: TableCommit) -> Result<Table> {
        self.sent.store(true, Ordering::Relaxed);
        self.catalog.update_table(commit).await.map_err(|error| {
            self.retryable.store(error.retryable(), Ordering::Relaxed);
            error.with_retryable(false)
        })
    }

    async fn list_namespaces(&self, _: Option<&NamespaceIdent>) -> Result<Vec<NamespaceIdent>> {
        unused()
    }
    async fn create_namespace(
        &self,
        _: &NamespaceIdent,
        _: HashMap<String, String>,
    ) -> Result<Namespace> {
        unused()
    }
    async fn get_namespace(&self, _: &NamespaceIdent) -> Result<Namespace> {
        unused()
    }
    async fn namespace_exists(&self, _: &NamespaceIdent) -> Result<bool> {
        unused()
    }
    async fn update_namespace(&self, _: &NamespaceIdent, _: HashMap<String, String>) -> Result<()> {
        unused()
    }
    async fn drop_namespace(&self, _: &NamespaceIdent) -> Result<()> {
        unused()
    }
    async fn list_tables(&self, _: &NamespaceIdent) -> Result<Vec<TableIdent>> {
        unused()
    }
    async fn create_table(&self, _: &NamespaceIdent, _: TableCreation) -> Result<Table> {
        unused()
    }
    async fn drop_table(&self, _: &TableIdent) -> Result<()> {
        unused()
    }
    async fn purge_table(&self, _: &TableIdent) -> Result<()> {
        unused()
    }
    async fn table_exists(&self, _: &TableIdent) -> Result<bool> {
        unused()
    }
    async fn rename_table(&self, _: &TableIdent, _: &TableIdent) -> Result<()> {
        unused()
    }
    async fn register_table(&self, _: &TableIdent, _: String) -> Result<Table> {
        unused()
    }
}
