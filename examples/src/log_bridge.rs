use observe::Emitter;
use observe::Level;
use observe::TerminalSink;
use observe_log::LogBridge;

fn main() {
    LogBridge::new().install().unwrap();
    let emitter = Emitter::builder()
        .resource("service", "api")
        .logs(Level::Info, TerminalSink::new())
        .build();
    emitter.context().with("request_id", "req-1").run(|| {
        log::info!(target: "db::pool", rows = 12u64, elapsed_s = 0.042f64; "executed query");
    });
}
