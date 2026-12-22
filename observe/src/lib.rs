#![forbid(unsafe_code)]

pub use jiff::Timestamp;

mod context;
pub use self::context::Context;

mod emitter;
pub use self::emitter::Emitter;
pub use self::emitter::EmitterBuilder;

mod event;
pub use self::event::Attributes;
pub use self::event::Event;
pub use self::event::Fields;
pub use self::event::Level;
pub use self::event::OwnedEvent;
pub use self::event::Value;

mod sink;
pub use self::sink::JsonSink;
pub use self::sink::MemorySink;
pub use self::sink::Sink;
pub use self::sink::TerminalSink;

mod macros;
