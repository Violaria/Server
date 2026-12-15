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
    Command: Command,
}
/// The commands of root help, by what they act on.
const CommandGroups: [(&str, &[&str]); 3] = [
    ("Service", &["init", "serve"]),
    ("Data", &["backup", "restore"]),
    (
        "Access",
        &[
            "principal",
            "key",
            "login",
            "device-identity",
            "sandbox-reserve",
        ],
    ),
];
const ConfigHelp: &str = "Server configuration file; server.json in the armillarium configuration directory when omitted";
#[derive(Subcommand)]
#[command(rename_all = "kebab-case")]
enum Command {
    /// Manage the private device signing identity and export public trust.
    DeviceIdentity {
        #[arg(long,value_name="FILE",help=ConfigHelp)]
        Config: Option<PathBuf>,
        #[command(subcommand)]
        Action: DeviceIdentityAction,
    },
    /// Reserve the public identity of a managed sandbox guest: its device,
    /// key and folder identifiers. Prints the identity for the manager's
    /// inventory and the Host's configuration.
    SandboxReserve {
        /// Manager that runs the instance.
        #[arg(long)]
        Manager: String,
        /// Instance name on that manager.
        #[arg(long)]
        Instance: String,
        /// Principal the guest device belongs to.
        #[arg(long)]
        Principal: String,
        /// SHA-256 of the read-only raw template.
        #[arg(long)]
        TemplateDigest: String,
        /// Workspace path inside the guest.
        #[arg(long, default_value = "/work")]
        Path: String,
        /// Generation of the identity; each replacement of the guest takes the next one.
        #[arg(long, default_value_t = 1)]
        Generation: u64,
    },
    /// Create an empty server configuration and its private browser session key.
    Init {
        #[arg(long, value_name = "FILE", help = ConfigHelp)]
        Config: Option<PathBuf>,
    },
    /// Serve authenticated local HTTP and durable Session events.
    Serve {
        #[arg(long, value_name = "FILE", help = ConfigHelp)]
        Config: Option<PathBuf>,
    },
    /// Create a consistent database and artifact backup in a new directory.
    Backup {
        #[arg(long, value_name = "FILE", help = ConfigHelp)]
        Config: Option<PathBuf>,
        /// New directory that receives the backup.
        #[arg(long, value_name = "DIRECTORY")]
        Destination: PathBuf,
    },
    /// Verify a backup and restore it into a new isolated data directory.
    Restore {
        /// Backup directory to verify and restore.
        #[arg(long, value_name = "DIRECTORY")]
        Backup: PathBuf,
        /// New data directory that receives the restored data.
        #[arg(long, value_name = "DIRECTORY")]
        Destination: PathBuf,
    },
    /// Manage principals on the host while the service is stopped.
    Principal {
        #[command(subcommand)]
        Action: PrincipalAction,
    },
    /// Manage keys on the host while the service is stopped.
    Key {
        #[command(subcommand)]
        Action: KeyAction,
    },
    /// Manage the accounts that sign in to the web console with a password.
    Login {
        #[command(subcommand)]
        Action: LoginAction,
    },
}
#[derive(Subcommand)]
#[command(rename_all = "kebab-case")]
enum LoginAction {
    /// Grant an existing administrator and its key read and management of all mobile terminals.
    GrantMobileDirectory {
        /// For an existing directory administrator, also enable mobile use and control.
        #[arg(long)]
        Interaction: bool,
        #[arg(long, value_name = "FILE", help = ConfigHelp)]
        Config: Option<PathBuf>,
        /// Existing web console account that will receive mobile access.
        #[arg(long, value_name = "NAME")]
        Account: String,
    },
    /// Create an account, or replace its key and password; the password is read from the terminal.
    Set {
        #[arg(long, value_name = "FILE", help = ConfigHelp)]
        Config: Option<PathBuf>,
        /// Name entered on the login page.
        #[arg(long, value_name = "NAME")]
        Account: String,
        /// ID of the key whose access a login opens, as `armillarium key create` printed it.
        #[arg(long, value_name = "ID")]
        Key: String,
    },
    /// Remove an account; browser sessions it opened stay until they expire or log out.
    Remove {
        #[arg(long, value_name = "FILE", help = ConfigHelp)]
        Config: Option<PathBuf>,
        /// Name of the account to remove.
        #[arg(long, value_name = "NAME")]
        Account: String,
    },
    /// List the accounts and the keys they open.
    List {
        #[arg(long, value_name = "FILE", help = ConfigHelp)]
        Config: Option<PathBuf>,
    },
}
#[derive(Subcommand)]
#[command(rename_all = "kebab-case")]
enum PrincipalAction {
    /// Create an owner principal holding every scope and every grant.
    Create {
        #[arg(long, value_name = "FILE", help = ConfigHelp)]
        Config: Option<PathBuf>,
        /// ID of the new principal.
        #[arg(long, value_name = "ID")]
        Id: String,
        /// Name shown for the principal.
        #[arg(long, value_name = "NAME")]
        Name: String,
    },
}
#[derive(Subcommand)]
#[command(rename_all = "kebab-case")]
enum KeyAction {
    /// Issue a key with its principal's access and print it once.
    Create {
        #[arg(long, value_name = "FILE", help = ConfigHelp)]
        Config: Option<PathBuf>,
        /// ID of the principal that holds the key.
        #[arg(long, value_name = "ID")]
        Principal: String,
        /// Name shown for the key.
        #[arg(long, value_name = "NAME")]
        Name: String,
        /// RFC 3339 time at which the key expires; a key without one is valid until revoked.
        #[arg(long, value_name = "TIME")]
        ExpiresAt: Option<String>,
    },
}
/// Label and value rows, the labels padded to the widest one and to `least`.
fn Block(Rows: &[(&str, String)], Least: usize) -> String {
    let Width = Rows.iter().fold(Least, |Width, Row| Width.max(Row.0.len()));
    Rows.iter()
        .map(|(Label, Value)| format!("  {Label:Width$}  {Value}"))
        .collect::<Vec<_>>()
        .join("\n")
}
/// The commands and options of the program.
fn Root() -> clap::Command {
    use clap::{Arg, ArgAction};
    let Command = Cli::command()
        .disable_help_flag(true)
        .disable_help_subcommand(true)
        .disable_version_flag(true)
        .arg(
            Arg::new("Help")
                .short('h')
                .long("help")
                .action(ArgAction::Help)
                .global(true)
                .help("Print help"),
        )
        .arg(
            Arg::new("Version")
                .short('V')
                .long("version")
                .action(ArgAction::Version)
                .help("Print version"),
        );
    Command.clone().override_help(RootHelp(&Command))
}
/// The arguments, with the commands and options among them in the spelling this program gives them.
fn Spelled(
    Root: &clap::Command,
    Arguments: impl Iterator<Item = std::ffi::OsString>,
) -> Vec<std::ffi::OsString> {
    let Same = |Own: &str, Given: &str| {
        Own.replace('-', "")
            .eq_ignore_ascii_case(&Given.replace('-', ""))
    };
    let mut Current = Root;
    let mut Spelled = Vec::new();
    for (Index, Argument) in Arguments.enumerate() {
        let Some(Word) = Argument.to_str() else {
            Spelled.push(Argument);
            continue;
        };
        let Known = if Index == 0 {
            None
        } else if let Some(Given) = Word.strip_prefix("--") {
            let (Name, Value) = match Given.split_once('=') {
                Some((Name, Value)) => (Name, Some(Value)),
                None => (Given, None),
            };
            Root.get_arguments()
                .chain(Current.get_arguments())
                .filter_map(clap::Arg::get_long)
                .find(|Own| Same(Own, Name))
                .map(|Own| match Value {
                    Some(Value) => format!("--{Own}={Value}"),
                    None => format!("--{Own}"),
                })
        } else if let Some(Next) = Current
            .get_subcommands()
            .find(|Next| Same(Next.get_name(), Word))
        {
            Current = Next;
            Some(Next.get_name().to_owned())
        } else {
            None
        };
        Spelled.push(Known.map_or(Argument, std::ffi::OsString::from));
    }
    Spelled
}
/// Root help: the commands under their groups, then the options.
fn RootHelp(Command: &clap::Command) -> String {
    let Described = |Command: Option<&clap::Command>| match Command.and_then(|C| C.get_about()) {
        Some(About) => About.to_string(),
        None => String::new(),
    };
    let About = |Name: &str| Described(Command.find_subcommand(Name));
    let mut Text = format!(
        "armillarium {} — {}\n\nUsage: armillarium <command> [options]\n",
        env!("CARGO_PKG_VERSION"),
        Described(Some(Command))
    );
    let Options = [
        ("-h, --help", "Print help".to_owned()),
        ("-V, --version", "Print version".to_owned()),
    ];
    // One column of descriptions under every heading.
    let Width = CommandGroups
        .iter()
        .flat_map(|Group| Group.1.iter())
        .chain(Options.iter().map(|Option| &Option.0))
        .fold(0, |Width, Label| Width.max(Label.len()));
    for (Group, Names) in CommandGroups {
        let Rows: Vec<_> = Names.iter().map(|Name| (*Name, About(Name))).collect();
        Text.push_str(&format!("\n{Group}\n{}\n", Block(&Rows, Width)));
    }
    Text.push_str(&format!(
        "\nOptions\n{}\n\nOptions of a command: armillarium <command> --help\n",
        Block(&Options, Width)
    ));
    Text
}
/// One line read from standard input, without echo on a terminal.
fn ReadSecret(Prompt: &str) -> ArmillaryServerPorts::Result<String> {
    use std::io::{BufRead, IsTerminal, Write};
    let Failed = || ArmillaryServerPorts::Fault::New("Login.Input", "Could not read the password");
    let Terminal = std::io::stdin().is_terminal();
    let Echo = |On: bool| {
        std::process::Command::new("stty")
            .arg(if On { "echo" } else { "-echo" })
            .stdin(std::process::Stdio::inherit())
            .status()
            .map_err(|_| Failed())
    };
    if Terminal {
        eprint!("{Prompt}");
        std::io::stderr().flush().map_err(|_| Failed())?;
        Echo(false)?;
    }
    let mut Line = String::new();
    let Read = std::io::stdin().lock().read_line(&mut Line);
    if Terminal {
        Echo(true)?;
        eprintln!();
    }
    Read.map_err(|_| Failed())?;
    Ok(Line.trim_end_matches(['\r', '\n']).to_owned())
}
/// The new password of an account: asked twice on a terminal, once from a pipe.
fn NewPassword() -> ArmillaryServerPorts::Result<String> {
    use std::io::IsTerminal;
    let Password = ReadSecret("Password: ")?;
    if Password.chars().count() < 8 || Password.len() > 1024 {
        return Err(ArmillaryServerPorts::Fault::New(
            "Login.Password",
            "A password has 8 to 1024 characters",
        ));
    }
    if std::io::stdin().is_terminal() && ReadSecret("Repeat the password: ")? != Password {
        return Err(ArmillaryServerPorts::Fault::New(
            "Login.Password",
            "The passwords differ",
        ));
    }
    Ok(Password)
}
/// The Host of a configuration, opened as its local owner for one command.
async fn OwnerHost(
    Config: Option<PathBuf>,
) -> ArmillaryServerPorts::Result<std::sync::Arc<ArmillaryServerCore::Host>> {
    let Config = Config::Read(&Config::Path(Config)?).await?;
    ArmillaryServerCore::Host::Open(
        Config.Host,
        ArmillaryServerCore::HostExtensions::New(ArmillaryServerOrchestration::Executors()),
    )
    .await
}
#[tokio::main]
async fn main() {
    if let Err(Error) = Execute().await {
        eprintln!("{}", Failure(&Error));
        std::process::exit(1);
    }
}
/// A fault for the operator: its code, its message, then each parameter on
/// its own row. Parameters carry the reason when there is one (a refused
/// sandbox's output, a field).
fn Failure(Error: &ArmillaryServerPorts::Fault) -> String {
    let mut Text = format!("error: {}\n  {}", Error.Code, Error.Message);
    let Rows: Vec<_> = Error
        .Params
        .as_object()
        .into_iter()
        .flatten()
        .map(|(Name, Value)| {
            let Value = match Value {
                serde_json::Value::String(Text) => Text.replace('\n', "\n    "),
                Other => Other.to_string(),
            };
            (Name.as_str(), Value)
        })
        .collect();
    if !Rows.is_empty() {
        Text.push('\n');
        Text.push_str(&Block(&Rows, 0));
    }
    Text
}
/// Completes when the process is interrupted. A listener that cannot be
/// installed completes it too: serving then drains and stops, and the cause is
/// written to the error stream.
async fn Interrupted() {
    if let Err(Error) = tokio::signal::ctrl_c().await {
        eprintln!("server.signal: {Error}");
    }
}
async fn GrantMobileDirectory(
    Interaction: bool,
    Config: Option<PathBuf>,
    Account: String,
) -> ArmillaryServerPorts::Result<()> {
    let Config = Config::Read(&Config::Path(Config)?).await?;
    let Logins = Armillarium::ReadLogins(&Armillarium::LoginFile(&Config)).await?;
    let Login = Logins.Accounts.get(&Account).ok_or_else(|| {
        ArmillaryServerPorts::Fault::New("Login.Missing", "Account does not exist")
    })?;
    if Logins
        .Accounts
        .values()
        .filter(|L| L.KeyId == Login.KeyId)
        .count()
        != 1
    {
        return Err(ArmillaryServerPorts::Fault::New(
            "Login.Shared",
            "Multiple accounts use this key",
        ));
    }
    let Store = ArmillaryStore::Store::Open(&Config.Host.DataDir).await?;
    let Caller = &ArmillaryServerCore::Caller::LocalOwner;
    let Changed = if Interaction {
        Store.GrantMobileInteraction(Caller, &Login.KeyId).await
    } else {
        Store.GrantMobileDirectory(Caller, &Login.KeyId).await
    };
    Store.Close().await;
    let Access = if Interaction {
        "Mobile interaction"
    } else {
        "Mobile directory"
    };
    if Changed? {
        println!("{Access} access granted");
    } else {
        println!("{Access} access already granted");
    }
    Ok(())
}

/// The `login` commands: the accounts that sign in to the web console with a password.
async fn Login(Action: LoginAction) -> ArmillaryServerPorts::Result<()> {
    match Action {
        LoginAction::GrantMobileDirectory {
            Config,
            Account,
            Interaction,
        } => {
            GrantMobileDirectory(Interaction, Config, Account).await?;
        }
        LoginAction::Set {
            Config,
            Account,
            Key,
        } => {
            if !Armillarium::ValidAccount(&Account) {
                return Err(ArmillaryServerPorts::Fault::New(
                    "Login.Account",
                    "An account name has 1 to 64 characters without control characters or leading space",
                ));
            }
            let Config = Config::Read(&Config::Path(Config)?).await?;
            let File = Armillarium::LoginFile(&Config);
            let mut Logins = Armillarium::ReadLogins(&File).await?;
            let Password = NewPassword()?;
            let Hash = tokio::task::spawn_blocking(move || Armillarium::HashPassword(&Password))
                .await
                .map_err(|_| {
                    ArmillaryServerPorts::Fault::New(
                        "Login.Password",
                        "Could not hash the password",
                    )
                })?;
            Logins.Accounts.insert(
                Account.clone(),
                Armillarium::Login {
                    KeyId: Key.clone(),
                    Hash,
                },
            );
            Armillarium::WriteLogins(&File, &Logins)?;
            println!(
                "{}\nThe key is checked at each login; a revoked or expired key refuses it.",
                Block(
                    &[
                        ("Account", Account),
                        ("Key", Key),
                        ("File", File.display().to_string()),
                    ],
                    0
                )
            );
        }
        LoginAction::Remove { Config, Account } => {
            let Config = Config::Read(&Config::Path(Config)?).await?;
            let File = Armillarium::LoginFile(&Config);
            let mut Logins = Armillarium::ReadLogins(&File).await?;
            if Logins.Accounts.remove(&Account).is_none() {
                return Err(ArmillaryServerPorts::Fault::New(
                    "Login.NotFound",
                    "No such account",
                ));
            }
            Armillarium::WriteLogins(&File, &Logins)?;
            println!("Removed account {Account}");
        }
        LoginAction::List { Config } => {
            let Config = Config::Read(&Config::Path(Config)?).await?;
            let Logins = Armillarium::ReadLogins(&Armillarium::LoginFile(&Config)).await?;
            if Logins.Accounts.is_empty() {
                println!("No accounts");
            }
            let Rows: Vec<_> = Logins
                .Accounts
                .iter()
                .map(|(Account, Login)| (Account.as_str(), Login.KeyId.clone()))
                .collect();
            if !Rows.is_empty() {
                println!("{}", Block(&Rows, 0));
            }
        }
    }
    Ok(())
}

#[derive(Subcommand)]
#[command(rename_all = "kebab-case")]
enum DeviceIdentityAction {
    /// Create the private signing keys once.
    Create,
    /// Replace both keys offline. Every device must verify them again.
    Rotate,
    /// Print public verification material for an independently trusted channel.
    Show {
        /// Include the device TLS public key pin for IP or proxy mode.
        #[arg(long)]
        Pin: bool,
    },
}

async fn Execute() -> ArmillaryServerPorts::Result<()> {
    let Command = Root();
    let Arguments = Spelled(&Command, std::env::args_os());
    let Cli = match Cli::from_arg_matches(&Command.get_matches_from(Arguments)) {
        Ok(Cli) => Cli,
        Err(Error) => Error.exit(),
    };
    match Cli.Command {
        Command::Restore {
            Backup,
            Destination,
        } => {
            ArmillaryStore::Store::Restore(&Backup, &Destination).await?;
            println!("Backup restored into {}", Destination.display());
        }
        Command::Login { Action } => Login(Action).await?,
        Command::Init { Config } => {
            let Path = Config::Path(Config)?;
            Armillarium::Initialize(&Path).await?;
            println!("Created {}", Path.display());
        }
        Command::SandboxReserve {
            Manager,
            Instance,
            Principal,
            TemplateDigest,
            Path,
            Generation,
        } => {
            let Identity = ArmillaryServerCore::ReserveGuest(
                Manager,
                Instance,
                Generation,
                Principal,
                TemplateDigest,
                &Path,
            )?;
            println!("{}", serde_json::json!(Identity));
        }
        Command::DeviceIdentity { Config, Action } => {
            let Config = Config::Read(&Config::Path(Config)?).await?;
            use Armillarium::DeviceEndpoint::{Provision, PublicTrust};
            match Action {
                DeviceIdentityAction::Create => Provision(&Config, false)?,
                DeviceIdentityAction::Rotate => Provision(&Config, true)?,
                DeviceIdentityAction::Show { Pin } => {
                    let Trust = PublicTrust(&Config, Pin).await?;
                    println!("{}", serde_json::json!(Trust));
                }
            }
        }
        Command::Serve { Config } => {
            let Path = Config::Path(Config)?;
            let Config = Config::Read(&Path).await?;
            #[cfg(target_os = "linux")]
            let Service = match Armillarium::SandboxManagement::Assemble(
                Config.SandboxManagement.as_ref(),
            )? {
                Some((Extensions, Activation)) => {
                    let Service = Service::NewWithExtensions(Config, Extensions).await?;
                    if let Err(Error) = Activation.Run(&Service).await {
                        Service.Stop().await;
                        return Err(Error);
                    }
                    Service
                }
                None => Service::New(Config).await?,
            };
            #[cfg(not(target_os = "linux"))]
            let Service = Service::New(Config).await?;
            let Listener = match tokio::net::TcpListener::bind(Service.Config.Bind).await {
                Ok(Listener) => Listener,
                Err(Error) => {
                    Service.Stop().await;
                    return Err(ArmillaryServerPorts::Fault::New(
                        "Server.Listen",
                        Error.to_string(),
                    ));
                }
            };
            let Address = Listener.local_addr().map_err(|Error| {
                ArmillaryServerPorts::Fault::New("Server.Listen", Error.to_string())
            })?;
            let Prepared = Armillarium::Prepare(Service.clone(), Listener).await?;
            println!(
                "Armillarium {}\n{}",
                env!("CARGO_PKG_VERSION"),
                Block(
                    &[
                        ("Listening", format!("http://{Address}")),
                        ("Protocol", ArmillaryProtocol::CurrentProtocolVersion.into()),
                        ("Schema", ArmillaryStore::SchemaVersion.to_string()),
                        ("Data", Service.Config.Host.DataDir.display().to_string()),
                        (
                            "Web client",
                            match &Service.Config.WebDirectory {
                                Some(Directory) => Directory.display().to_string(),
                                None => "not served".into(),
                            },
                        ),
                        ("Configuration", Path.display().to_string()),
                    ],
                    0
                )
            );
            Prepared
                .Run(async {
                    #[cfg(unix)]
                    {
                        if let Ok(mut Term) = tokio::signal::unix::signal(
                            tokio::signal::unix::SignalKind::terminate(),
                        ) {
                            tokio::select! {
                                _ = tokio::signal::ctrl_c() => {}
                                _ = Term.recv() => {}
                            }
                        } else {
                            Interrupted().await;
                        }
                    }
                    #[cfg(not(unix))]
                    {
                        Interrupted().await;
                    }
                })
                .await?;
        }
        Command::Principal {
            Action: PrincipalAction::Create { Config, Id, Name },
        } => {
            let Host = OwnerHost(Config).await?;
            let Access = serde_json::json!({
                "Scopes": ArmillaryProtocol::Scopes,
                "Grants": {"Phones": {"Kind": "All"}, "Models": {"Kind": "All"}, "Recipes": {"Kind": "All"}, "Workspaces": {"Kind": "All"}}
            });
            let Created = Host
                .CreatePrincipal(
                    &ArmillaryServerCore::Caller::LocalOwner,
                    serde_json::from_value(
                        serde_json::json!({"Id": Id, "Name": Name, "Access": Access}),
                    )
                    .map_err(|Error| {
                        ArmillaryServerPorts::Fault::New("Request.Invalid", Error.to_string())
                    })?,
                )
                .await;
            Host.Stop().await;
            println!("Created principal {}", Created?.Id);
        }
        Command::Key {
            Action:
                KeyAction::Create {
                    Config,
                    Principal,
                    Name,
                    ExpiresAt,
                },
        } => {
            let Host = OwnerHost(Config).await?;
            let Issued = async {
                let Owner = Host.Principal(&Principal).await?;
                let mut Create = serde_json::json!({"Name": Name, "Access": Owner.Access});
                if let Some(ExpiresAt) = ExpiresAt {
                    Create["ExpiresAt"] = serde_json::json!(ExpiresAt);
                }
                Host.CreateKey(
                    &ArmillaryServerCore::Caller::LocalOwner,
                    &Principal,
                    serde_json::from_value(Create).map_err(|Error| {
                        ArmillaryServerPorts::Fault::New("Request.Invalid", Error.to_string())
                    })?,
                )
                .await
            }
            .await;
            Host.Stop().await;
            let Issued = Issued?;
            println!(
                "{}\nThe key is shown only this once:\n{}",
                Block(
                    &[
                        ("Key", Issued.Key.KeyId.clone()),
                        ("Principal", Principal),
                        ("Name", Issued.Key.Name.clone()),
                        (
                            "Expires",
                            match &Issued.Key.ExpiresAt {
                                Some(Time) => Time.clone(),
                                None => "Never".into(),
                            },
                        ),
                    ],
                    0
                ),
                Issued.Secret
            );
        }
        Command::Backup {
            Config,
            Destination,
        } => {
            let Config = Config::Read(&Config::Path(Config)?).await?;
            let Store = ArmillaryStore::Store::Open(&Config.Host.DataDir).await?;
            Store.Backup(&Destination).await?;
            Store.Close().await;
            println!("Backup created at {}", Destination.display());
        }
    }
    Ok(())
}

#[cfg(test)]
mod Tests {
    use super::{Cli, CommandGroups, Failure, RootHelp};
    use ArmillaryServerPorts::Fault;
    use clap::CommandFactory;

    #[test]
    fn AStartFailureShowsItsCodeMessageAndEachParameter() {
        assert_eq!(
            Failure(&Fault::New("Store.Locked", "Locked")),
            "error: Store.Locked\n  Locked"
        );
        let Refused = Fault::New("Platform.Sandbox", "No sandbox")
            .Param("Detail", "bwrap: no\nsecond line")
            .Param("Uid", 1000);
        assert_eq!(
            Failure(&Refused),
            "error: Platform.Sandbox\n  No sandbox\n  Detail  bwrap: no\n    second line\n  Uid     1000"
        );
    }
    #[test]
    fn RootHelpGroupsEveryCommandAndEveryOptionIsDescribed() {
        let Command = Cli::command();
        let Help = RootHelp(&Command);
        for Sub in Command.get_subcommands() {
            let Name = Sub.get_name();
            let Groups = CommandGroups
                .iter()
                .filter(|Group| Group.1.contains(&Name))
                .count();
            assert_eq!(Groups, 1, "{Name}");
            let About = Sub.get_about().unwrap().to_string();
            assert!(Help.contains(&format!("{Name}  ")) && Help.contains(&About));
            let Leaves: Vec<_> = Sub.get_subcommands().collect();
            for Leaf in if Leaves.is_empty() { vec![Sub] } else { Leaves } {
                for Argument in Leaf.get_arguments() {
                    assert!(
                        Argument.get_help().is_some(),
                        "{Name} {}",
                        Argument.get_id()
                    );
                }
            }
        }
    }
}
