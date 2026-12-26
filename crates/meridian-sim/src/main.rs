use clap::Parser;
use meridian_sim::run_seed;

#[derive(Debug, Parser)]
#[command(name = "meridian-sim", about = "Meridian Deterministic Simulation Testing runner")]
struct Cli {
    /// Number of sequential seeds to simulate
    #[arg(long, default_value_t = 1000)]
    seeds: u64,

    /// Starting seed (default 1)
    #[arg(long, default_value_t = 1)]
    start_seed: u64,
}

fn main() {
    let cli = Cli::parse();
    let start = std::time::Instant::now();
    let mut events = 0usize;
    let mut crashes = 0usize;
    let mut violations = 0usize;

    for seed in cli.start_seed..(cli.start_seed + cli.seeds) {
        let rep = run_seed(seed);
        events += rep.events_committed;
        crashes += rep.crashes_survived;
        violations += rep.security_violations_caught;
    }

    println!(
        "PASS: {} seeds completed in {:.2}s (events={}, crashes_survived={}, security_violations_caught={})",
        cli.seeds,
        start.elapsed().as_secs_f64(),
        events,
        crashes,
        violations
    );
}
