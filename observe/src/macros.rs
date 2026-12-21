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

#[doc(hidden)]
#[macro_export]
macro_rules! __record {
    (@value $key:ident) => { &$key };
    (@value $key:ident = $value:expr) => { &$value };
    ($level:expr, $name:expr $(, $key:ident $(= $value:expr)?)* $(,)?) => {{
        let level = $level;
        if let ::core::option::Option::Some(ctx) = $crate::Context::current_if_enabled(level) {
            let event_name: &'static str = $name;
            let ($($key,)*) = ($($crate::__record!(@value $key $(= $value)?),)*);
            ctx.emit(event_name, level, $crate::Fields(&[
                $({
                    let name = ::core::stringify!($key);
                    (name.strip_prefix("r#").unwrap_or(name), $key as $crate::Value<'_>)
                }),*
            ]));
        }
    }};
}

#[macro_export]
macro_rules! event {
    ($($tt:tt)*) => { $crate::__record!(::core::option::Option::None, $($tt)*) };
}

#[macro_export]
macro_rules! error {
    ($($tt:tt)*) => { $crate::__record!(::core::option::Option::Some($crate::Level::Error), $($tt)*) };
}

#[macro_export]
macro_rules! warn {
    ($($tt:tt)*) => { $crate::__record!(::core::option::Option::Some($crate::Level::Warn), $($tt)*) };
}

#[macro_export]
macro_rules! info {
    ($($tt:tt)*) => { $crate::__record!(::core::option::Option::Some($crate::Level::Info), $($tt)*) };
}

#[macro_export]
macro_rules! debug {
    ($($tt:tt)*) => { $crate::__record!(::core::option::Option::Some($crate::Level::Debug), $($tt)*) };
}
