//! Trains a topic's zstd dictionary (`WIRE.md` §14), and lists or switches the stored ones.
//!
//! `REDIS_URL`, `STREAMS_KEY_PREFIX` and `STREAMS_HASH_TAG` are read as the services read them.

use std::process::ExitCode;

use redisevents::Connection;
use redisevents::admin::dictionary::TrainOptions;
use redisevents::admin::stream_admin::StreamAdmin;
use redisevents::wire::keys::Keys;

const USAGE: &str = "usage: redisevents-train --topic <name> [--dry-run | --list | --off | --use <id>] [--url <redis url>] [--samples <n>] [--max-size <bytes>]
  (none)      train, and install the dictionary if it is better
  --dry-run   measure only; install nothing
  --list      show the stored dictionaries
  --off       write plain zstd; keeps every dictionary
  --use <id>  write with a stored dictionary
  --url       default: $REDIS_URL, else redis://127.0.0.1:6379";

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum Action {
    Train,
    DryRun,
    List,
    Off,
    Use(u32),
}

#[derive(Debug)]
struct Args {
    topic: String,
    url: String,
    action: Action,
    train: TrainOptions,
}

fn parse(mut args: impl Iterator<Item = String>, url: Option<String>) -> Result<Args, String> {
    let mut topic = None;
    let mut url = url.unwrap_or_else(|| "redis://127.0.0.1:6379".to_owned());
    let mut actions = Vec::new();
    let mut train = TrainOptions::default();
    while let Some(flag) = args.next() {
        let action = match flag.as_str() {
            "--dry-run" => Some(Action::DryRun),
            "--list" => Some(Action::List),
            "--off" => Some(Action::Off),
            _ => None,
        };
        if let Some(action) = action {
            actions.push(action);
            continue;
        }
        let value = args.next().ok_or_else(|| format!("{flag} needs a value"))?;
        let number = || {
            value
                .parse()
                .map_err(|_| format!("{flag}: '{value}' is not a number"))
        };
        match flag.as_str() {
            "--topic" => topic = Some(value),
            "--url" => url = value,
            "--samples" => train.samples = number()?,
            "--max-size" => train.max_size = number()?,
            "--use" => actions.push(Action::Use(
                value
                    .parse()
                    .map_err(|_| format!("--use: '{value}' is not a dictionary id"))?,
            )),
            _ => return Err(format!("unknown option {flag}")),
        }
    }
    let topic = topic.ok_or("--topic is required")?;
    if actions.len() > 1 {
        return Err("give only one of --dry-run, --list, --off, --use".to_owned());
    }
    let action = actions.first().copied().unwrap_or(Action::Train);
    Ok(Args {
        topic,
        url,
        action,
        train,
    })
}

async fn run(args: Args) -> redisevents::Result<()> {
    let admin = StreamAdmin::new(Connection::connect(&args.url).await?, Keys::from_env());
    match args.action {
        Action::List => return list(&admin, &args.topic).await,
        Action::Off => {
            admin.stop_using_dictionary(&args.topic).await?;
            return list(&admin, &args.topic).await;
        }
        Action::Use(id) => {
            admin.use_dictionary(&args.topic, id).await?;
            return list(&admin, &args.topic).await;
        }
        Action::Train | Action::DryRun => {}
    }
    let dry_run = args.action == Action::DryRun;
    let layout = admin.read_topic_layout(&args.topic).await?;
    let report = if dry_run {
        admin
            .measure_dictionary(&args.topic, &layout, &args.train)
            .await?
    } else {
        admin
            .train_dictionary(&args.topic, &layout, &args.train)
            .await?
    };
    println!("topic              {}", args.topic);
    println!("messages sampled   {}", report.samples);
    println!(
        "size now           {:.1}% of plain",
        report.current_ratio * 100.0
    );
    println!("new dictionary     {:.1}% of plain", report.ratio * 100.0);
    let outcome = if report.installed {
        format!("installed as dictionary {}", report.dictionary_id)
    } else if dry_run {
        "dry run, nothing changed".to_owned()
    } else {
        "not installed: no better than what writers use now".to_owned()
    };
    println!("result             {outcome}");
    Ok(())
}

async fn list(admin: &StreamAdmin, topic: &str) -> redisevents::Result<()> {
    let stored = admin.list_dictionaries(topic).await?;
    println!("topic              {topic}");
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
    Ok(())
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
        Ok(()) => ExitCode::SUCCESS,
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
    fn options_are_read_and_the_rest_default() {
        let parsed = args("--topic a:b --dry-run --samples 500").expect("parses");
        assert_eq!(
            (parsed.topic.as_str(), parsed.action, parsed.train.samples),
            ("a:b", Action::DryRun, 500)
        );
        assert_eq!(parsed.train.max_size, TrainOptions::default().max_size);
        assert_eq!(args("--topic a").expect("parses").action, Action::Train);
        assert_eq!(
            args("--topic a --use 7").expect("parses").action,
            Action::Use(7)
        );
    }

    #[test]
    fn a_missing_topic_a_bad_number_and_an_unknown_option_are_refused() {
        assert!(args("--dry-run").is_err());
        assert!(args("--topic a --samples many").is_err());
        assert!(args("--topic a --install yes").is_err());
        assert!(args("--topic a --off --list").is_err());
    }
}
