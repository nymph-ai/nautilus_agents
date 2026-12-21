//! `nautilus-agent`: observe a NautilusTrader gateway, propose a reduction, read a receipt.
//!
//! ```text
//! nautilus-agent [--addr HOST:PORT] observe
//! nautilus-agent [--addr HOST:PORT] reduce (--position ID | --instrument ID) --quantity Q
//!                [--key IDEMPOTENCY_KEY] [--trace PATH] [--policy NAME@VERSION]
//! nautilus-agent [--addr HOST:PORT] receipt REQUEST_ID
//! ```
//!
//! `reduce` runs a policy through the SDK's `ProposalRunner` against a fresh observation, records the
//! agent trace (reference-only capture), checks the proposal with the local `AdvisoryValidator`, and
//! submits it only when every advisory check is clear. The gateway still decides: it revalidates
//! everything and may reject a proposal the local checks cleared.

use std::{
    process::ExitCode,
    time::{Duration, SystemTime, UNIX_EPOCH},
};

use nautilus_agents::{
    assurance::{
        advisory::AdvisoryValidator,
        recording::{RecorderConfig, TraceRecorder},
        trace::{PolicyMetadata, TraceOutcome},
    },
    authoring::{
        policy::{ProposalDecision, ProposalError, ProposalFuture, ProposalPolicy},
        runner::{ProposalRunner, RunnerConfig},
    },
    client::AgentClient,
    protocol::{
        identity::{IdempotencyKey, RequestId},
        live::{LiveIntent, LiveProposal, LiveProposalRequest, ReducePosition},
        observation::{Observation, ObservationPayload},
        value::{Quantity, TimestampNs},
        version::PROTOCOL_VERSION,
    },
    transport::HttpAgentClient,
};

/// Reduces the position named by id or instrument by an explicit quantity.
struct ExplicitReduce {
    position: Option<String>,
    instrument: Option<String>,
    quantity: Quantity,
}

impl ProposalPolicy for ExplicitReduce {
    fn propose<'a>(&'a self, observation: &'a Observation) -> ProposalFuture<'a> {
        Box::pin(async move {
            let ObservationPayload::Live(live) = &observation.payload;
            let found = live.positions.iter().find(|p| {
                self.position.as_deref() == Some(p.position_id.as_str())
                    || self.instrument.as_deref() == Some(p.instrument_id.as_str())
            });
            let Some(position) = found else {
                return Err(ProposalError::Internal {
                    message: "no observed position matches".to_owned(),
                });
            };
            Ok(ProposalDecision::Propose(LiveProposal {
                intent: LiveIntent::ReducePosition(ReducePosition {
                    position_id: position.position_id.clone(),
                    instrument_id: position.instrument_id.clone(),
                    quantity: self.quantity.clone(),
                }),
            }))
        })
    }
}

#[derive(Default)]
struct Args {
    addr: Option<String>,
    command: Option<String>,
    positional: Vec<String>,
    position: Option<String>,
    instrument: Option<String>,
    quantity: Option<String>,
    key: Option<String>,
    trace: Option<String>,
    policy: Option<String>,
}

fn parse_args() -> Result<Args, String> {
    let mut args = Args::default();
    let mut it = std::env::args().skip(1);
    while let Some(arg) = it.next() {
        let mut value = || it.next().ok_or_else(|| format!("{arg} needs a value"));
        match arg.as_str() {
            "--addr" => args.addr = Some(value()?),
            "--position" => args.position = Some(value()?),
            "--instrument" => args.instrument = Some(value()?),
            "--quantity" => args.quantity = Some(value()?),
            "--key" => args.key = Some(value()?),
            "--trace" => args.trace = Some(value()?),
            "--policy" => args.policy = Some(value()?),
            other if other.starts_with("--") => return Err(format!("unknown option {other}")),
            other if args.command.is_none() => args.command = Some(other.to_owned()),
            other => args.positional.push(other.to_owned()),
        }
    }
    Ok(args)
}

fn now() -> TimestampNs {
    let nanos = SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .map_or(0, |d| d.as_nanos());
    TimestampNs::new(u64::try_from(nanos).unwrap_or(u64::MAX))
}

fn print_json<T: serde::Serialize>(value: &T) {
    match serde_json::to_string_pretty(value) {
        Ok(text) => println!("{text}"),
        Err(e) => eprintln!("encoding failed: {e}"),
    }
}

fn reduce(client: &HttpAgentClient, args: &Args) -> Result<(), String> {
    if args.position.is_none() == args.instrument.is_none() {
        return Err("reduce needs exactly one of --position or --instrument".to_owned());
    }
    let quantity = Quantity::parse(args.quantity.as_deref().ok_or("reduce needs --quantity")?)
        .map_err(|e| format!("--quantity: {e}"))?;
    let (name, version) = args
        .policy
        .as_deref()
        .unwrap_or("explicit-reduce@0.1.0")
        .split_once('@')
        .ok_or("--policy is NAME@VERSION")?;
    let observation = client.observe().map_err(|e| e.to_string())?;
    let runner = ProposalRunner::new(
        ExplicitReduce {
            position: args.position.clone(),
            instrument: args.instrument.clone(),
            quantity,
        },
        RunnerConfig {
            policy: PolicyMetadata {
                name: name.to_owned(),
                version: version.to_owned(),
            },
            timeout: Duration::from_secs(5),
        },
    );
    let trace = pollster::block_on(runner.run(&observation));
    let recorder = TraceRecorder::new(
        args.trace.as_deref().unwrap_or("agent-traces.jsonl"),
        RecorderConfig::default(),
    );
    recorder
        .record_trace(&trace)
        .map_err(|e| format!("trace recording failed: {e}"))?;
    let proposal = match &trace.outcome {
        TraceOutcome::Proposed(proposal) => proposal.clone(),
        outcome => return Err(format!("policy produced no proposal: {outcome:?}")),
    };
    let report = AdvisoryValidator.evaluate(&observation, &proposal, now());
    if !report.is_clear() {
        for finding in &report.findings {
            eprintln!(
                "advisory {:?} at {}: {}",
                finding.code, finding.field, finding.message
            );
        }
        return Err("advisory checks failed; nothing submitted".to_owned());
    }
    let request_id = RequestId::new();
    let key = args
        .key
        .clone()
        .unwrap_or_else(|| format!("nautilus-agent-{request_id}"));
    let request = LiveProposalRequest {
        version: PROTOCOL_VERSION,
        request_id,
        idempotency_key: IdempotencyKey::new(key).map_err(|e| format!("--key: {e}"))?,
        observation: observation.reference(),
        agent_trace_id: Some(trace.trace_id.clone()),
        proposal,
    };
    request.validate().map_err(|e| e.to_string())?;
    let response = pollster::block_on(client.submit(&request)).map_err(|e| e.to_string())?;
    print_json(&response);
    Ok(())
}

fn run() -> Result<(), String> {
    let args = parse_args()?;
    let addr = args.addr.clone().unwrap_or_else(|| {
        std::env::var("NAUTILUS_AGENT_ADDR").unwrap_or_else(|_| "127.0.0.1:7781".to_owned())
    });
    let client = HttpAgentClient::new(addr, Duration::from_secs(15));
    match args.command.as_deref() {
        Some("observe") => {
            print_json(&client.observe().map_err(|e| e.to_string())?);
            Ok(())
        }
        Some("reduce") => reduce(&client, &args),
        Some("receipt") => {
            let id = args.positional.first().ok_or("receipt needs a REQUEST_ID")?;
            let id = RequestId::parse(id).map_err(|e| e.to_string())?;
            let response = pollster::block_on(client.receipt(&id)).map_err(|e| e.to_string())?;
            print_json(&response);
            Ok(())
        }
        _ => Err("usage: nautilus-agent [--addr HOST:PORT] observe | reduce ... | receipt ID".to_owned()),
    }
}

fn main() -> ExitCode {
    match run() {
        Ok(()) => ExitCode::SUCCESS,
        Err(message) => {
            eprintln!("nautilus-agent: {message}");
            ExitCode::FAILURE
        }
    }
}
