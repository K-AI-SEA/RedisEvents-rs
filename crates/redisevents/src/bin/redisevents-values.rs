//! Trains, switches and applies the zstd dictionaries of compressed values (`WIRE.md` §15).
//!
//! `REDIS_URL`, `STREAMS_KEY_PREFIX` and `STREAMS_HASH_TAG` are read as the services read them.

use std::process::ExitCode;

use redisevents::Connection;
use redisevents::admin::dictionary::TrainOptions;
use redisevents::admin::stream_admin::StreamAdmin;
use redisevents::values::ValueCompression;
use redisevents::wire::keys::Keys;

const USAGE: &str = "usage: redisevents-values <command> --name <env:domain:family> [--url <redis url>]
  train --pattern <glob> [--samples <n>] [--max-size <bytes>]   train, and install if it is better
  list                                                          show the stored dictionaries
  use <id>                                                      write with a stored dictionary
  off                                                           write plain zstd; keeps every dictionary
  rewrite --pattern <glob> [--off]                              compress the stored values, or with --off restore them
  --url default: $REDIS_URL, else redis://127.0.0.1:6379";

/// Smaller than a stream's: every process that reads the values holds one.
const MAX_SIZE: usize = 16 * 1024;

#[derive(Debug, Clone, PartialEq, Eq)]
enum Command {
    Train { pattern: String },
    List,
    Use(u32),
    Off,
    Rewrite { pattern: String, off: bool },
}

#[derive(Debug)]
struct Args {
    name: String,
    url: String,
    command: Command,
    train: TrainOptions,
}

fn parse(mut args: impl Iterator<Item = String>, url: Option<String>) -> Result<Args, String> {
    let command = args.next().ok_or("a command is required")?;
    let id = if command == "use" {
        let id = args.next().ok_or("use needs a dictionary id")?;
        Some(
            id.parse()
                .map_err(|_| format!("use: '{id}' is not a dictionary id"))?,
        )
    } else {
        None
    };
    let mut url = url.unwrap_or_else(|| "redis://127.0.0.1:6379".to_owned());
    let (mut name, mut pattern, mut off) = (None, None, false);
    let mut train = TrainOptions {
        max_size: MAX_SIZE,
        ..TrainOptions::default()
    };
    while let Some(flag) = args.next() {
        if flag == "--off" && command == "rewrite" {
            off = true;
            continue;
        }
        let value = args.next().ok_or_else(|| format!("{flag} needs a value"))?;
        let number = || {
            value
                .parse()
                .map_err(|_| format!("{flag}: '{value}' is not a number"))
        };
        match flag.as_str() {
            "--name" => name = Some(value),
            "--url" => url = value,
            "--pattern" => pattern = Some(value),
            "--samples" if command == "train" => train.samples = number()?,
            "--max-size" if command == "train" => train.max_size = number()?,
            _ => return Err(format!("unknown option {flag}")),
        }
    }
    let name = name.ok_or("--name is required")?;
    let needed = || pattern.clone().ok_or("--pattern is required");
    let command = match (command.as_str(), id) {
        ("train", _) => Command::Train { pattern: needed()? },
        ("rewrite", _) => Command::Rewrite {
            pattern: needed()?,
            off,
        },
        ("list", _) => Command::List,
        ("off", _) => Command::Off,
        ("use", Some(id)) => Command::Use(id),
        _ => return Err(format!("unknown command {command}")),
    };
    Ok(Args {
        name,
        url,
        command,
        train,
    })
}

/// Whether everything asked for was done.
async fn run(args: Args) -> redisevents::Result<bool> {
    let admin = StreamAdmin::new(Connection::connect(&args.url).await?, Keys::from_env());
    let name = args.name.as_str();
    match &args.command {
        Command::List => {}
        Command::Off => admin.stop_using_value_dictionary(name).await?,
        Command::Use(id) => admin.use_value_dictionary(name, *id).await?,
        Command::Train { pattern } => {
            let report = admin
                .train_value_dictionary(name, pattern, &args.train)
                .await?;
            println!("values sampled     {}", report.samples);
            println!(
                "size now           {:.1}% of plain",
                report.current_ratio * 100.0
            );
            println!("new dictionary     {:.1}% of plain", report.ratio * 100.0);
            if report.installed {
                println!(
                    "result             installed as dictionary {}",
                    report.dictionary_id
                );
            } else {
                println!("result             not installed: no better than what writers use now");
            }
            return Ok(true);
        }
        Command::Rewrite { pattern, off } => {
            let compression = if *off {
                ValueCompression::None
            } else {
                ValueCompression::Zstd
            };
            let report = admin.rewrite_values(name, pattern, compression).await?;
            println!("scanned            {}", report.scanned);
            println!("rewritten          {}", report.rewritten);
            println!("skipped, changed   {}", report.skipped_changed);
            println!("unreadable         {}", report.unreadable);
            return Ok(report.unreadable == 0);
        }
    }
    let stored = admin.list_value_dictionaries(name).await?;
    for id in &stored.ids {
        let mark = if stored.current == Some(*id) {
            "  (current)"
        } else {
            ""
        };
        println!("dictionary         {id}{mark}");
    }
    if stored.current.is_none() {
        println!("writers use        zstd without a dictionary");
    }
    Ok(true)
}

fn main() -> ExitCode {
    let args = match parse(std::env::args().skip(1), std::env::var("REDIS_URL").ok()) {
        Ok(args) => args,
        Err(error) => {
            eprintln!("{error}\n{USAGE}");
            return ExitCode::from(2);
        }
    };
    let runtime = match tokio::runtime::Builder::new_current_thread()
        .enable_all()
        .build()
    {
        Ok(runtime) => runtime,
        Err(error) => {
            eprintln!("{error}");
            return ExitCode::FAILURE;
        }
    };
    match runtime.block_on(run(args)) {
        Ok(true) => ExitCode::SUCCESS,
        Ok(false) => ExitCode::FAILURE,
        Err(error) => {
            eprintln!("{error}");
            ExitCode::FAILURE
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn args(line: &str) -> Result<Args, String> {
        parse(line.split_whitespace().map(str::to_owned), None)
    }

    #[test]
    fn commands_are_read() {
        let train = args("train --name a --pattern a:*").expect("parses");
        assert_eq!(
            train.command,
            Command::Train {
                pattern: "a:*".to_owned()
            }
        );
        assert_eq!(train.train.max_size, MAX_SIZE);
        assert_eq!(
            args("use 7 --name a").expect("parses").command,
            Command::Use(7)
        );
        assert_eq!(
            args("rewrite --name a --pattern a:* --off")
                .expect("parses")
                .command,
            Command::Rewrite {
                pattern: "a:*".to_owned(),
                off: true
            }
        );
    }

    #[test]
    fn a_missing_name_or_pattern_and_an_unknown_option_are_refused() {
        assert!(args("list").is_err());
        assert!(args("rewrite --name a").is_err());
        assert!(args("list --name a --off").is_err());
        assert!(args("use x --name a").is_err());
        assert!(args("delete --name a").is_err());
    }
}
