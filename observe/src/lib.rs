// Copyright 2026 andylokandy
//
// Licensed under the Apache License, Version 2.0 (the "License");
// you may not use this file except in compliance with the License.
// You may obtain a copy of the License at
//
//     http://www.apache.org/licenses/LICENSE-2.0
//
// Unless required by applicable law or agreed to in writing, software
// distributed under the License is distributed on an "AS IS" BASIS,
// WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
// See the License for the specific language governing permissions and
// limitations under the License.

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
