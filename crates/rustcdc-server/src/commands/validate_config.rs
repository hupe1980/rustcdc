use std::path::Path;

use crate::{cli::ValidateConfigArgs, config, error::AppError, redaction::redact_secrets};

pub async fn execute(args: ValidateConfigArgs, config_path: Option<&Path>) -> Result<(), AppError> {
    let config_path = config_path.ok_or(crate::error::ConfigError::NoConfigFile)?;

    // `config::load` already runs validation; errors surface as `AppError`.
    let config = config::load(config_path)?;

    if args.print_json {
        // The verdict goes to standard error, so standard output is one JSON document.
        eprintln!("Configuration valid (api_version={})", config.api_version);
        let json = serde_json::to_string_pretty(&config)
            .map_err(|e| AppError::Other(format!("cannot render the configuration: {e}")))?;
        println!("{}", redact_secrets(&json));
    } else {
        println!("Configuration valid (api_version={})", config.api_version);
    }

    Ok(())
}
