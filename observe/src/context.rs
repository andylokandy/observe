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

use std::cell::Cell;
use std::cell::RefCell;
use std::fmt;
use std::future::Future;
use std::pin::Pin;
use std::task;
use std::task::Poll;

use crate::Attributes;
use crate::Emitter;
use crate::Fields;
use crate::Level;

thread_local! {
    static CURRENT: RefCell<Option<Context>> = const { RefCell::new(None) };
    static EMITTING: Cell<bool> = const { Cell::new(false) };
}

#[derive(Clone, Default)]
pub struct Context {
    emitter: Emitter,
    attributes: Attributes,
}

impl Context {
    pub(crate) fn new(emitter: Emitter) -> Self {
        Self {
            emitter,
            attributes: Attributes::default(),
        }
    }

    pub fn current() -> Self {
        CURRENT
            .try_with(|slot| slot.borrow().clone())
            .ok()
            .flatten()
            .unwrap_or_default()
    }

    pub fn current_if_enabled(level: Option<Level>) -> Option<Self> {
        if EMITTING.get() {
            return None;
        }
        CURRENT
            .try_with(|slot| {
                let active = slot.borrow();
                let ctx = active.as_ref()?;
                ctx.emitter.enabled(level).then(|| ctx.clone())
            })
            .ok()
            .flatten()
    }

    pub fn with(&self, key: &str, value: impl fmt::Display) -> Self {
        let mut next = self.clone();
        next.attributes.insert(key, value);
        next
    }

    pub fn child(&self, id: impl fmt::Display) -> Self {
        let mut next = self.clone();
        next.attributes.child(id);
        next
    }

    pub fn get(&self, key: &str) -> Option<&str> {
        self.attributes.get(key)
    }

    pub fn run<R>(&self, f: impl FnOnce() -> R) -> R {
        struct Restore(Option<Context>);

        impl Drop for Restore {
            fn drop(&mut self) {
                let _ = CURRENT.try_with(|slot| slot.replace(self.0.take()));
            }
        }

        let _restore = CURRENT.try_with(|slot| Restore(slot.replace(Some(self.clone()))));
        f()
    }

    pub fn bind<F: Future>(&self, future: F) -> impl Future<Output = F::Output> + use<F> {
        Bound {
            context: self.clone(),
            future: Some(future),
        }
    }

    pub fn emit(&self, name: &str, level: Option<Level>, body: Fields<'_>) {
        struct Reset;

        impl Drop for Reset {
            fn drop(&mut self) {
                EMITTING.set(false);
            }
        }

        if EMITTING.replace(true) {
            return;
        }
        let _reset = Reset;
        self.emitter.emit(&self.attributes, name, level, body);
    }
}

pin_project_lite::pin_project! {
    struct Bound<F> {
        context: Context,
        #[pin]
        future: Option<F>,
    }

    impl<F> PinnedDrop for Bound<F> {
        fn drop(this: Pin<&mut Self>) {
            let mut this = this.project();
            this.context.run(|| this.future.set(None));
        }
    }
}

impl<F: Future> Future for Bound<F> {
    type Output = F::Output;

    fn poll(self: Pin<&mut Self>, cx: &mut task::Context<'_>) -> Poll<F::Output> {
        let this = self.project();
        this.context
            .run(|| this.future.as_pin_mut().unwrap().poll(cx))
    }
}
