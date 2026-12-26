use clap::Parser;
use meridian_sim::{SeedReport, run_seed};
use std::sync::atomic::{AtomicU64, Ordering};

#[derive(Debug, Parser)]
#[command(
    name = "meridian-sim",
    about = "Meridian Deterministic Simulation Testing runner"
)]
struct Cli {
    /// Number of sequential seeds to simulate
    #[arg(long, default_value_t = 5000)]
    seeds: u64,

    /// Starting seed (default 1)
    #[arg(long, default_value_t = 1)]
    start_seed: u64,

    /// Worker thread count (0 = automatic based on available parallelism)
    #[arg(long, default_value_t = 0)]
    threads: usize,
}

fn main() {
    let cli = Cli::parse();
    let start = std::time::Instant::now();
    let end_seed = cli.start_seed.saturating_add(cli.seeds);
    let worker_count = if cli.threads > 0 {
        cli.threads
    } else {
        std::thread::available_parallelism()
            .map(|n| n.get())
            .unwrap_or(1)
    }
    .min(cli.seeds.max(1) as usize);

    let next_seed = AtomicU64::new(cli.start_seed);

    let partial_reports: Vec<Vec<SeedReport>> = std::thread::scope(|scope| {
        let handles: Vec<_> = (0..worker_count)
            .map(|_| {
                let next_seed_ref = &next_seed;
                scope.spawn(move || {
                    let mut local = Vec::new();
                    loop {
                        let seed = next_seed_ref.fetch_add(1, Ordering::Relaxed);
                        if seed >= end_seed {
                            break;
                        }
                        local.push(run_seed(seed));
                    }
                    local
                })
            })
            .collect();
        handles
            .into_iter()
            .map(|h| {
                h.join()
                    .expect("simulation worker panicked on invariant violation")
            })
            .collect()
    });

    let mut events = 0usize;
    let mut crashes = 0usize;
    let mut violations = 0usize;
    let mut outbox_intents = 0usize;
    let mut outbox_reconciliations = 0usize;
    let mut dag_nodes = 0usize;
    let mut critic_verdicts = 0usize;
    let mut memory_checks = 0usize;
    let mut compactions = 0usize;
    let mut proactive_ticks = 0usize;

    for chunk in partial_reports {
        for rep in chunk {
            events += rep.events_committed;
            crashes += rep.crashes_survived;
            violations += rep.security_violations_caught;
            outbox_intents += rep.outbox_intents_verified;
            outbox_reconciliations += rep.outbox_reconciliations;
            dag_nodes += rep.dag_nodes_verified;
            critic_verdicts += rep.critic_verdicts_verified;
            memory_checks += rep.memory_checks_verified;
            compactions += rep.compactions_verified;
            proactive_ticks += rep.proactive_ticks_verified;
        }
    }

    println!(
        "PASS: {} seeds completed in {:.2}s (events={}, crashes_survived={}, outbox_intents={}, outbox_reconciliations={}, dag_nodes={}, critic_verdicts={}, memory_checks={}, compactions={}, proactive_ticks={}, security_violations_caught={}, invariant_violations=0)",
        cli.seeds,
        start.elapsed().as_secs_f64(),
        events,
        crashes,
        outbox_intents,
        outbox_reconciliations,
        dag_nodes,
        critic_verdicts,
        memory_checks,
        compactions,
        proactive_ticks,
        violations
    );
}
