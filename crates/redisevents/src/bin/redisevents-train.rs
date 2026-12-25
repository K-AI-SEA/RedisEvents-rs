//! Trains a topic's zstd dictionary (`WIRE.md` §14) and prints what it gains.
//!
//! `REDIS_URL`, `STREAMS_KEY_PREFIX` and `STREAMS_HASH_TAG` are read as the services read them.

use std::process::ExitCode;

use redisevents::Connection;
use redisevents::admin::dictionary::TrainOptions;
use redisevents::admin::stream_admin::StreamAdmin;
use redisevents::wire::keys::Keys;

const USAGE: &str = "usage: redisevents-train --topic <name> [--dry-run] [--url <redis url>] [--samples <n>] [--max-size <bytes>]
  --dry-run   measure only; install nothing
  --url       default: $REDIS_URL, else redis://127.0.0.1:6379";

#[derive(Debug)]
struct Args {
    topic: String,
    url: String,
    dry_run: bool,
    train: TrainOptions,
}

fn parse(mut args: impl Iterator<Item = String>, url: Option<String>) -> Result<Args, String> {
    let mut topic = None;
    let mut url = url.unwrap_or_else(|| "redis://127.0.0.1:6379".to_owned());
    let mut dry_run = false;
    let mut train = TrainOptions::default();
    while let Some(flag) = args.next() {
        if flag == "--dry-run" {
            dry_run = true;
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
            _ => return Err(format!("unknown option {flag}")),
        }
    }
    let topic = topic.ok_or("--topic is required")?;
    Ok(Args {
        topic,
        url,
        dry_run,
        train,
    })
}

async fn run(args: Args) -> redisevents::Result<()> {
    let admin = StreamAdmin::new(Connection::connect(&args.url).await?, Keys::from_env());
    let layout = admin.read_topic_layout(&args.topic).await?;
    let report = if args.dry_run {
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
    } else if args.dry_run {
        "dry run, nothing changed".to_owned()
    } else {
        "not installed: no better than what writers use now".to_owned()
    };
    println!("result             {outcome}");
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
            (parsed.topic.as_str(), parsed.dry_run, parsed.train.samples),
            ("a:b", true, 500)
        );
        assert_eq!(parsed.train.max_size, TrainOptions::default().max_size);
        assert!(!args("--topic a").expect("parses").dry_run);
    }

    #[test]
    fn a_missing_topic_a_bad_number_and_an_unknown_option_are_refused() {
        assert!(args("--dry-run").is_err());
        assert!(args("--topic a --samples many").is_err());
        assert!(args("--topic a --install yes").is_err());
    }
}
