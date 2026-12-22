use observe::Emitter;
use observe::Level;
use observe::TerminalSink;
use observe_tracing::TracingBridge;

fn main() {
    TracingBridge::new().install().unwrap();
    let emitter = Emitter::builder()
        .resource("service", "gateway")
        .logs(Level::Info, TerminalSink::new())
        .build();
    emitter.context().with("request_id", "req-1").run(|| {
        let _span = tracing::info_span!("request", method = "POST", path = "/v1/orders").entered();
        tracing::info!(target: "hyper::client", status = 200u16, "upstream response received");
        tracing::warn!(target: "sqlx::pool", waited_s = 0.018f64, "connection pool saturated");
    });
}
