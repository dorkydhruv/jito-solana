use {
    crate::{admin_rpc_service, commands::Result},
    clap::{App, Arg, ArgMatches, SubCommand, values_t_or_exit},
    std::path::Path,
};

pub fn shred_receiver_address<'a>() -> Arg<'a, 'a> {
    Arg::with_name("shred_receiver_address")
        .long("shred-receiver-address")
        .value_name("SHRED_RECEIVER_ADDRESS")
        .takes_value(true)
        .multiple(true)
        .number_of_values(1)
        .help(
            "Validator will mirror this validator's own broadcast shreds to these addresses in \
             addition to normal turbine operation. Pass this option multiple times or use \
             comma-separated ip:port or host:port entries. Hostnames resolve to IPv4 addresses \
             only. Up to 32 unique addresses are allowed. Set to empty string to configure an \
             empty explicit receiver list.",
        )
}

pub fn shred_retransmit_receiver_address<'a>() -> Arg<'a, 'a> {
    Arg::with_name("shred_retransmit_receiver_address")
        .long("shred-retransmit-receiver-address")
        .value_name("SHRED_RETRANSMIT_RECEIVER_ADDRESS")
        .takes_value(true)
        .multiple(true)
        .number_of_values(1)
        .help(
            "Validator will mirror TVU retransmit-stage shreds to these addresses in addition to \
             normal turbine operation. This applies only to shreds that enter retransmit; it does \
             not mirror this validator's own leader broadcast path. Pass this option multiple \
             times or use comma-separated ip:port or host:port entries. Hostnames resolve to IPv4 \
             addresses only. Up to 32 unique addresses are allowed. Set to empty string to \
             disable.",
        )
}

pub fn shred_receiver_command<'a>() -> App<'a, 'a> {
    SubCommand::with_name("set-shred-receiver-address")
        .about("Set leader-broadcast shred receiver address(es)")
        .arg(shred_receiver_address().required(true))
}

pub fn shred_retransmit_receiver_command<'a>() -> App<'a, 'a> {
    SubCommand::with_name("set-shred-retransmit-receiver-address")
        .about("Set TVU retransmit-stage shred receiver address(es)")
        .arg(shred_retransmit_receiver_address().required(true))
}

pub fn set_shred_receiver_execute(
    subcommand_matches: &ArgMatches,
    ledger_path: &Path,
) -> Result<()> {
    let addr = values_t_or_exit!(subcommand_matches, "shred_receiver_address", String).join(",");
    let admin_client = admin_rpc_service::connect(ledger_path);
    admin_rpc_service::runtime()
        .block_on(async move { admin_client.await?.set_shred_receiver_address(addr).await })?;
    Ok(())
}

pub fn set_shred_retransmit_receiver_execute(
    subcommand_matches: &ArgMatches,
    ledger_path: &Path,
) -> Result<()> {
    let addr = values_t_or_exit!(
        subcommand_matches,
        "shred_retransmit_receiver_address",
        String
    )
    .join(",");
    let admin_client = admin_rpc_service::connect(ledger_path);
    admin_rpc_service::runtime().block_on(async move {
        admin_client
            .await?
            .set_shred_retransmit_receiver_address(addr)
            .await
    })?;
    Ok(())
}
