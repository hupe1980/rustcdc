use crate::core::{Error, Result};

use super::{SqlServerConnection, query};

pub(super) async fn connect_sqlserver_with_probe(connection: &SqlServerConnection) -> Result<()> {
    connection.config.validate()?;
    {
        let state = connection.state.lock().await;
        if state.connected {
            return Err(Error::StateError(
                "sqlserver connection already established".into(),
            ));
        }
    }

    #[cfg(not(feature = "tls"))]
    {
        return Err(Error::ConfigError(
            "sqlserver connector requires crate feature 'tls'; plaintext transport is disabled"
                .into(),
        ));
    }

    #[cfg(feature = "tls")]
    {
        let snapshot = connection.prereq_probe.probe(&connection.config).await?;
        query::validate_prereq_snapshot(&connection.config, &snapshot)?;

        let mut state = connection.state.lock().await;
        state.connected = true;
        connection.logger.source_connected();
        Ok(())
    }
}
