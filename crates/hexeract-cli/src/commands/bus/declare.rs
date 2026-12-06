use std::path::PathBuf;

use clap::Args;
use hexeract_bus_rabbitmq::ensure_topology;

use crate::commands::bus::topology;
use crate::commands::bus::transport_security::TransportSecurityArgs;
use crate::conn_string::ConnString;
use crate::error::CliError;

/// CLI arguments for `hexeract bus declare`.
#[derive(Args, Debug)]
pub(crate) struct DeclareArgs {
    /// AMQP connection string (e.g. `amqps://guest:guest@broker:5671`).
    ///
    /// A broker outside loopback requires `amqps://`; plain `amqp://` is
    /// refused unless `--insecure-plaintext` is passed.
    ///
    /// Carries broker credentials in its userinfo component. Prefer
    /// setting `HEXERACT_BUS_URL` in the environment over passing this on
    /// the command line: argv is readable by every local user via
    /// `/proc/<pid>/cmdline` or `ps aux`, and shells persist it in history.
    #[arg(long, env = "HEXERACT_BUS_URL", hide_env_values = true)]
    conn: ConnString,
    /// Path to the TOML topology file.
    #[arg(long)]
    topology: PathBuf,
    #[command(flatten)]
    transport: TransportSecurityArgs,
}

impl DeclareArgs {
    pub(crate) async fn run(self) -> Result<(), CliError> {
        let raw =
            std::fs::read_to_string(&self.topology).map_err(|e| CliError::Fatal(Box::new(e)))?;
        let (exchanges, queues, bindings) =
            topology::parse(&raw).map_err(|e| CliError::Fatal(Box::new(e)))?;

        let connection = self.transport.connect(self.conn.as_str()).await?;
        ensure_topology(&connection, &exchanges, &queues, &bindings)
            .await
            .map_err(|e| CliError::Fatal(Box::new(e)))?;

        println!(
            "declared {} exchange(s), {} queue(s), {} binding(s)",
            exchanges.len(),
            queues.len(),
            bindings.len()
        );
        Ok(())
    }
}
