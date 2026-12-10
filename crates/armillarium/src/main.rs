use Armillarium::{Config, Service};
use clap::{CommandFactory, FromArgMatches, Parser, Subcommand};
use std::path::PathBuf;

#[derive(Parser)]
#[command(
    name = "armillarium",
    version,
    about = "Persistent Armillary runtime service"
)]
struct Cli {
    #[command(subcommand)]
    command: Command,
}
/// The commands of root help, by what they act on.
const GROUPS: [(&str, &[&str]); 3] = [
    ("Service", &["init", "serve"]),
    ("Data", &["backup", "restore"]),
    ("Access", &["principal", "key", "login"]),
];
const CONFIG_HELP: &str = "Server configuration file; server.json in the armillarium configuration directory when omitted";
#[derive(Subcommand)]
enum Command {
    /// Create an empty server configuration and its private browser session key.
    Init {
        #[arg(long, value_name = "FILE", help = CONFIG_HELP)]
        config: Option<PathBuf>,
    },
    /// Serve authenticated local HTTP and durable Session events.
    Serve {
        #[arg(long, value_name = "FILE", help = CONFIG_HELP)]
        config: Option<PathBuf>,
    },
    /// Create a consistent database and artifact backup in a new directory.
    Backup {
        #[arg(long, value_name = "FILE", help = CONFIG_HELP)]
        config: Option<PathBuf>,
        /// New directory that receives the backup.
        #[arg(long, value_name = "DIRECTORY")]
        destination: PathBuf,
    },
    /// Verify a backup and restore it into a new isolated data directory.
    Restore {
        /// Backup directory to verify and restore.
        #[arg(long, value_name = "DIRECTORY")]
        backup: PathBuf,
        /// New data directory that receives the restored data.
        #[arg(long, value_name = "DIRECTORY")]
        destination: PathBuf,
    },
    /// Manage principals on the host while the service is stopped.
    Principal {
        #[command(subcommand)]
        action: PrincipalAction,
    },
    /// Manage keys on the host while the service is stopped.
    Key {
        #[command(subcommand)]
        action: KeyAction,
    },
    /// Manage the accounts that sign in to the web console with a password.
    Login {
        #[command(subcommand)]
        action: LoginAction,
    },
}
#[derive(Subcommand)]
enum LoginAction {
    /// Create an account, or replace its key and password; the password is read from the terminal.
    Set {
        #[arg(long, value_name = "FILE", help = CONFIG_HELP)]
        config: Option<PathBuf>,
        /// Name entered on the login page.
        #[arg(long, value_name = "NAME")]
        account: String,
        /// ID of the key whose access a login opens, as `armillarium key create` printed it.
        #[arg(long, value_name = "ID")]
        key: String,
    },
    /// Remove an account; browser sessions it opened stay until they expire or log out.
    Remove {
        #[arg(long, value_name = "FILE", help = CONFIG_HELP)]
        config: Option<PathBuf>,
        /// Name of the account to remove.
        #[arg(long, value_name = "NAME")]
        account: String,
    },
    /// List the accounts and the keys they open.
    List {
        #[arg(long, value_name = "FILE", help = CONFIG_HELP)]
        config: Option<PathBuf>,
    },
}
#[derive(Subcommand)]
enum PrincipalAction {
    /// Create an owner principal holding every scope and every grant.
    Create {
        #[arg(long, value_name = "FILE", help = CONFIG_HELP)]
        config: Option<PathBuf>,
        /// ID of the new principal.
        #[arg(long, value_name = "ID")]
        id: String,
        /// Name shown for the principal.
        #[arg(long, value_name = "NAME")]
        name: String,
    },
}
#[derive(Subcommand)]
enum KeyAction {
    /// Issue a key with its principal's access and print it once.
    Create {
        #[arg(long, value_name = "FILE", help = CONFIG_HELP)]
        config: Option<PathBuf>,
        /// ID of the principal that holds the key.
        #[arg(long, value_name = "ID")]
        principal: String,
        /// Name shown for the key.
        #[arg(long, value_name = "NAME")]
        name: String,
        /// RFC 3339 time at which the key expires; a key without one is valid until revoked.
        #[arg(long, value_name = "TIME")]
        expiresAt: Option<String>,
    },
}
/// Label and value rows, the labels padded to the widest one and to `least`.
fn block(rows: &[(&str, String)], least: usize) -> String {
    let width = rows.iter().fold(least, |width, row| width.max(row.0.len()));
    rows.iter()
        .map(|(label, value)| format!("  {label:width$}  {value}"))
        .collect::<Vec<_>>()
        .join("\n")
}
/// Root help: the commands under their groups, then the options.
fn rootHelp(command: &clap::Command) -> String {
    let described = |command: Option<&clap::Command>| match command.and_then(|c| c.get_about()) {
        Some(about) => about.to_string(),
        None => String::new(),
    };
    let about = |name: &str| described(command.find_subcommand(name));
    let mut text = format!(
        "armillarium {} — {}\n\nUsage: armillarium <command> [options]\n",
        env!("CARGO_PKG_VERSION"),
        described(Some(command))
    );
    let options = [
        ("-h, --help", "Print help".to_owned()),
        ("-V, --version", "Print version".to_owned()),
    ];
    // One column of descriptions under every heading.
    let width = GROUPS
        .iter()
        .flat_map(|group| group.1.iter())
        .chain(options.iter().map(|option| &option.0))
        .fold(0, |width, label| width.max(label.len()));
    for (group, names) in GROUPS {
        let rows: Vec<_> = names.iter().map(|name| (*name, about(name))).collect();
        text.push_str(&format!("\n{group}\n{}\n", block(&rows, width)));
    }
    text.push_str(&format!(
        "\nOptions\n{}\n\nOptions of a command: armillarium <command> --help\n",
        block(&options, width)
    ));
    text
}
/// One line read from standard input, without echo on a terminal.
fn readSecret(prompt: &str) -> ArmillaryCore::Result<String> {
    use std::io::{BufRead, IsTerminal, Write};
    let failed = || ArmillaryCore::Fault::new("login.input", "Could not read the password");
    let terminal = std::io::stdin().is_terminal();
    let echo = |on: bool| {
        std::process::Command::new("stty")
            .arg(if on { "echo" } else { "-echo" })
            .stdin(std::process::Stdio::inherit())
            .status()
            .map_err(|_| failed())
    };
    if terminal {
        eprint!("{prompt}");
        std::io::stderr().flush().map_err(|_| failed())?;
        echo(false)?;
    }
    let mut line = String::new();
    let read = std::io::stdin().lock().read_line(&mut line);
    if terminal {
        echo(true)?;
        eprintln!();
    }
    read.map_err(|_| failed())?;
    Ok(line.trim_end_matches(['\r', '\n']).to_owned())
}
/// The new password of an account: asked twice on a terminal, once from a pipe.
fn newPassword() -> ArmillaryCore::Result<String> {
    use std::io::IsTerminal;
    let password = readSecret("Password: ")?;
    if password.chars().count() < 8 || password.len() > 1024 {
        return Err(ArmillaryCore::Fault::new(
            "login.password",
            "A password has 8 to 1024 characters",
        ));
    }
    if std::io::stdin().is_terminal() && readSecret("Repeat the password: ")? != password {
        return Err(ArmillaryCore::Fault::new(
            "login.password",
            "The passwords differ",
        ));
    }
    Ok(password)
}
/// The Host of a configuration, opened as its local owner for one command.
async fn ownerHost(
    config: Option<PathBuf>,
) -> ArmillaryCore::Result<std::sync::Arc<ArmillaryHost::Host>> {
    let config = Config::read(&Config::path(config)?).await?;
    ArmillaryHost::Host::open(config.host, ArmillaryHost::HostExtensions::default()).await
}
#[tokio::main]
async fn main() {
    if let Err(error) = execute().await {
        eprintln!("{}", failure(&error));
        std::process::exit(1);
    }
}
/// A fault for the operator: its code, its message, then each parameter on
/// its own row. Parameters carry the reason when there is one (a refused
/// sandbox's output, a field).
fn failure(error: &ArmillaryCore::Fault) -> String {
    let mut text = format!("error: {}\n  {}", error.code, error.message);
    let rows: Vec<_> = error
        .params
        .as_object()
        .into_iter()
        .flatten()
        .map(|(name, value)| {
            let value = match value {
                serde_json::Value::String(text) => text.replace('\n', "\n    "),
                other => other.to_string(),
            };
            (name.as_str(), value)
        })
        .collect();
    if !rows.is_empty() {
        text.push('\n');
        text.push_str(&block(&rows, 0));
    }
    text
}
/// Completes when the process is interrupted. A listener that cannot be
/// installed completes it too: serving then drains and stops, and the cause is
/// written to the error stream.
async fn interrupted() {
    if let Err(error) = tokio::signal::ctrl_c().await {
        eprintln!("server.signal: {error}");
    }
}
/// The `login` commands: the accounts that sign in to the web console with a password.
async fn login(action: LoginAction) -> ArmillaryCore::Result<()> {
    match action {
        LoginAction::Set {
            config,
            account,
            key,
        } => {
            if !Armillarium::validAccount(&account) {
                return Err(ArmillaryCore::Fault::new(
                    "login.account",
                    "An account name has 1 to 64 characters without control characters or leading space",
                ));
            }
            let config = Config::read(&Config::path(config)?).await?;
            let file = Armillarium::loginFile(&config);
            let mut logins = Armillarium::readLogins(&file).await?;
            let password = newPassword()?;
            let hash = tokio::task::spawn_blocking(move || Armillarium::hashPassword(&password))
                .await
                .map_err(|_| {
                    ArmillaryCore::Fault::new("login.password", "Could not hash the password")
                })?;
            logins.accounts.insert(
                account.clone(),
                Armillarium::Login {
                    keyId: key.clone(),
                    hash,
                },
            );
            Armillarium::writeLogins(&file, &logins)?;
            println!(
                "{}\nThe key is checked at each login; a revoked or expired key refuses it.",
                block(
                    &[
                        ("Account", account),
                        ("Key", key),
                        ("File", file.display().to_string()),
                    ],
                    0
                )
            );
        }
        LoginAction::Remove { config, account } => {
            let config = Config::read(&Config::path(config)?).await?;
            let file = Armillarium::loginFile(&config);
            let mut logins = Armillarium::readLogins(&file).await?;
            if logins.accounts.remove(&account).is_none() {
                return Err(ArmillaryCore::Fault::new(
                    "login.notFound",
                    "No such account",
                ));
            }
            Armillarium::writeLogins(&file, &logins)?;
            println!("Removed account {account}");
        }
        LoginAction::List { config } => {
            let config = Config::read(&Config::path(config)?).await?;
            let logins = Armillarium::readLogins(&Armillarium::loginFile(&config)).await?;
            if logins.accounts.is_empty() {
                println!("No accounts");
            }
            let rows: Vec<_> = logins
                .accounts
                .iter()
                .map(|(account, login)| (account.as_str(), login.keyId.clone()))
                .collect();
            if !rows.is_empty() {
                println!("{}", block(&rows, 0));
            }
        }
    }
    Ok(())
}

async fn execute() -> ArmillaryCore::Result<()> {
    let command = Cli::command();
    let command = command.clone().override_help(rootHelp(&command));
    let cli = match Cli::from_arg_matches(&command.get_matches()) {
        Ok(cli) => cli,
        Err(error) => error.exit(),
    };
    match cli.command {
        Command::Restore {
            backup,
            destination,
        } => {
            ArmillaryStore::Store::restore(&backup, &destination).await?;
            println!("Backup restored into {}", destination.display());
        }
        Command::Login { action } => login(action).await?,
        Command::Init { config } => {
            let path = Config::path(config)?;
            Armillarium::initialize(&path).await?;
            println!("Created {}", path.display());
        }
        Command::Serve { config } => {
            let path = Config::path(config)?;
            let config = Config::read(&path).await?;
            let service = Service::new(config).await?;
            let listener = tokio::net::TcpListener::bind(service.config.bind)
                .await
                .map_err(|error| ArmillaryCore::Fault::new("server.listen", error.to_string()))?;
            let address = listener
                .local_addr()
                .map_err(|error| ArmillaryCore::Fault::new("server.listen", error.to_string()))?;
            println!(
                "Armillarium {}\n{}",
                env!("CARGO_PKG_VERSION"),
                block(
                    &[
                        ("Listening", format!("http://{address}")),
                        ("Protocol", ArmillaryProtocol::CurrentProtocolVersion.into()),
                        ("Schema", ArmillaryStore::SCHEMA_VERSION.to_string()),
                        ("Data", service.config.host.dataDir.display().to_string()),
                        (
                            "Web client",
                            match &service.config.webDirectory {
                                Some(directory) => directory.display().to_string(),
                                None => "not served".into(),
                            },
                        ),
                        ("Configuration", path.display().to_string()),
                    ],
                    0
                )
            );
            Armillarium::serve(service, listener, async {
                #[cfg(unix)]
                {
                    if let Ok(mut term) =
                        tokio::signal::unix::signal(tokio::signal::unix::SignalKind::terminate())
                    {
                        tokio::select! {
                            _ = tokio::signal::ctrl_c() => {}
                            _ = term.recv() => {}
                        }
                    } else {
                        interrupted().await;
                    }
                }
                #[cfg(not(unix))]
                {
                    interrupted().await;
                }
            })
            .await?;
        }
        Command::Principal {
            action: PrincipalAction::Create { config, id, name },
        } => {
            let host = ownerHost(config).await?;
            let access = serde_json::json!({
                "scopes": ArmillaryProtocol::Scopes,
                "grants": {"models": {"kind": "all"}, "recipes": {"kind": "all"}, "workspaces": {"kind": "all"}}
            });
            let created = host
                .createPrincipal(
                    &ArmillaryHost::Caller::LocalOwner,
                    serde_json::from_value(
                        serde_json::json!({"id": id, "name": name, "access": access}),
                    )
                    .map_err(|error| {
                        ArmillaryCore::Fault::new("request.invalid", error.to_string())
                    })?,
                )
                .await;
            host.stop().await;
            println!("Created principal {}", created?.id);
        }
        Command::Key {
            action:
                KeyAction::Create {
                    config,
                    principal,
                    name,
                    expiresAt,
                },
        } => {
            let host = ownerHost(config).await?;
            let issued = async {
                let owner = host.principal(&principal).await?;
                let mut create = serde_json::json!({"name": name, "access": owner.access});
                if let Some(expiresAt) = expiresAt {
                    create["expiresAt"] = serde_json::json!(expiresAt);
                }
                host.createKey(
                    &ArmillaryHost::Caller::LocalOwner,
                    &principal,
                    serde_json::from_value(create).map_err(|error| {
                        ArmillaryCore::Fault::new("request.invalid", error.to_string())
                    })?,
                )
                .await
            }
            .await;
            host.stop().await;
            let issued = issued?;
            println!(
                "{}\nThe key is shown only this once:\n{}",
                block(
                    &[
                        ("Key", issued.key.keyId.clone()),
                        ("Principal", principal),
                        ("Name", issued.key.name.clone()),
                        (
                            "Expires",
                            match &issued.key.expiresAt {
                                Some(time) => time.clone(),
                                None => "never".into(),
                            },
                        ),
                    ],
                    0
                ),
                issued.secret
            );
        }
        Command::Backup {
            config,
            destination,
        } => {
            let config = Config::read(&Config::path(config)?).await?;
            let store = ArmillaryStore::Store::open(&config.host.dataDir).await?;
            store.backup(&destination).await?;
            store.close().await;
            println!("Backup created at {}", destination.display());
        }
    }
    Ok(())
}

#[cfg(test)]
mod Tests {
    use super::{Cli, GROUPS, failure, rootHelp};
    use ArmillaryCore::Fault;
    use clap::CommandFactory;

    #[test]
    fn aStartFailureShowsItsCodeMessageAndEachParameter() {
        assert_eq!(
            failure(&Fault::new("store.locked", "Locked")),
            "error: store.locked\n  Locked"
        );
        let refused = Fault::new("platform.sandbox", "No sandbox")
            .param("detail", "bwrap: no\nsecond line")
            .param("uid", 1000);
        assert_eq!(
            failure(&refused),
            "error: platform.sandbox\n  No sandbox\n  detail  bwrap: no\n    second line\n  uid     1000"
        );
    }
    #[test]
    fn rootHelpGroupsEveryCommandAndEveryOptionIsDescribed() {
        let command = Cli::command();
        let help = rootHelp(&command);
        for sub in command.get_subcommands() {
            let name = sub.get_name();
            let groups = GROUPS
                .iter()
                .filter(|group| group.1.contains(&name))
                .count();
            assert_eq!(groups, 1, "{name}");
            let about = sub.get_about().unwrap().to_string();
            assert!(help.contains(&format!("{name}  ")) && help.contains(&about));
            let leaves: Vec<_> = sub.get_subcommands().collect();
            for leaf in if leaves.is_empty() { vec![sub] } else { leaves } {
                for argument in leaf.get_arguments() {
                    assert!(
                        argument.get_help().is_some(),
                        "{name} {}",
                        argument.get_id()
                    );
                }
            }
        }
    }
}
