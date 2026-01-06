//! High-level SSE generator for Datastar.
//!
//! This module provides a [`ServerSentEventGenerator`] struct that abstracts away
//! SSE implementation details, similar to the Go SDK's `datastar.NewSSE()`.
//!
//! # Example
//!
//! ```rust,ignore
//! use datastar::axum::sse;
//!
//! async fn handler() -> impl IntoResponse {
//!     Sse::new(stream_fn(move |yielder| async move {
//!         let mut sse = sse(yielder);
//!
//!         sse.patch_elements("<div id='msg'>Hello</div>").await;
//!         sse.patch_signals(r#"{"count": 1}"#).await;
//!         sse.execute_script("console.log('hi')").await;
//!     }))
//! }
//! ```

use core::future::Future;

use crate::{
    DatastarEvent,
    execute_script::ExecuteScript,
    patch_elements::PatchElements,
    patch_signals::PatchSignals,
};

/// Trait for yielding SSE events to a stream.
///
/// This abstracts over different yielder implementations across frameworks:
/// - `asynk_strim::Yielder` for Axum/Warp
/// - Channel-based mechanisms for other frameworks
///
/// Implement this trait to integrate with custom streaming mechanisms.
pub trait SseYielder: Send {
    /// The error type returned when yielding fails.
    type Error;

    /// Yield a [`DatastarEvent`] to the SSE stream.
    fn yield_event(
        &mut self,
        event: DatastarEvent,
    ) -> impl Future<Output = Result<(), Self::Error>> + Send;
}

/// A high-level SSE generator that abstracts away framework-specific details.
///
/// This struct provides an ergonomic API similar to the Go SDK's `ServerSentEventGenerator`:
///
/// ```rust,ignore
/// let mut sse = datastar::axum::sse(yielder);
///
/// // Simple methods for common operations
/// sse.patch_elements("<div id='foo'>Hello</div>").await?;
/// sse.remove_element("#temp").await?;
/// sse.patch_signals(r#"{"count": 1}"#).await?;
/// sse.execute_script("console.log('hello')").await?;
/// sse.redirect("/new-page").await?;
///
/// // Use _with variants for advanced configuration
/// sse.patch_elements_with(
///     PatchElements::new(html)
///         .selector("#feed")
///         .mode(ElementPatchMode::After)
/// ).await?;
/// ```
#[derive(Debug)]
pub struct ServerSentEventGenerator<Y> {
    yielder: Y,
}

impl<Y: SseYielder> ServerSentEventGenerator<Y> {
    /// Create a new SSE generator with the given yielder.
    ///
    /// Prefer using the framework-specific factory functions:
    /// - `datastar::axum::sse(yielder)` for Axum
    /// - `datastar::warp::sse(yielder)` for Warp
    pub fn new(yielder: Y) -> Self {
        Self { yielder }
    }

    /// Patch HTML elements into the DOM.
    ///
    /// This is the simplest way to update elements. The HTML should include
    /// an element with an `id` attribute that Datastar will use to find and
    /// update the target element.
    ///
    /// # Example
    ///
    /// ```rust,ignore
    /// sse.patch_elements("<div id='message'>Hello, world!</div>").await?;
    /// ```
    pub async fn patch_elements(&mut self, html: impl Into<String>) -> Result<(), Y::Error> {
        let event = PatchElements::new(html).into_datastar_event();
        self.yielder.yield_event(event).await
    }

    /// Patch elements with custom configuration.
    ///
    /// Use this when you need to specify a selector, patch mode, or other options.
    ///
    /// # Example
    ///
    /// ```rust,ignore
    /// use datastar::prelude::{PatchElements, ElementPatchMode};
    ///
    /// sse.patch_elements_with(
    ///     PatchElements::new("<li>New item</li>")
    ///         .selector("#list")
    ///         .mode(ElementPatchMode::Append)
    /// ).await?;
    /// ```
    pub async fn patch_elements_with(&mut self, patch: PatchElements) -> Result<(), Y::Error> {
        self.yielder.yield_event(patch.into_datastar_event()).await
    }

    /// Remove an element from the DOM by CSS selector.
    ///
    /// # Example
    ///
    /// ```rust,ignore
    /// sse.remove_element("#temp-notification").await?;
    /// ```
    pub async fn remove_element(&mut self, selector: impl Into<String>) -> Result<(), Y::Error> {
        let event = PatchElements::new_remove(selector).into_datastar_event();
        self.yielder.yield_event(event).await
    }

    /// Patch signals into the client-side signal store.
    ///
    /// Signals are reactive state that Datastar manages on the client.
    /// Pass a JSON string representing the signals to update.
    ///
    /// # Example
    ///
    /// ```rust,ignore
    /// sse.patch_signals(r#"{"count": 42, "name": "test"}"#).await?;
    /// ```
    pub async fn patch_signals(&mut self, signals: impl Into<String>) -> Result<(), Y::Error> {
        let event = PatchSignals::new(signals).into_datastar_event();
        self.yielder.yield_event(event).await
    }

    /// Patch signals with custom configuration.
    ///
    /// Use this when you need to set options like `only_if_missing`.
    ///
    /// # Example
    ///
    /// ```rust,ignore
    /// use datastar::prelude::PatchSignals;
    ///
    /// sse.patch_signals_with(
    ///     PatchSignals::new(r#"{"default": "value"}"#)
    ///         .only_if_missing(true)
    /// ).await?;
    /// ```
    pub async fn patch_signals_with(&mut self, patch: PatchSignals) -> Result<(), Y::Error> {
        self.yielder.yield_event(patch.into_datastar_event()).await
    }

    /// Execute JavaScript in the browser.
    ///
    /// The script will be executed in the context of the page.
    /// By default, the script tag is auto-removed after execution.
    ///
    /// # Example
    ///
    /// ```rust,ignore
    /// sse.execute_script("console.log('Hello from server!')").await?;
    /// ```
    pub async fn execute_script(&mut self, script: impl Into<String>) -> Result<(), Y::Error> {
        let event = ExecuteScript::new(script).into_datastar_event();
        self.yielder.yield_event(event).await
    }

    /// Execute a script with custom configuration.
    ///
    /// Use this when you need to set options like `auto_remove` or custom attributes.
    ///
    /// # Example
    ///
    /// ```rust,ignore
    /// use datastar::prelude::ExecuteScript;
    ///
    /// sse.execute_script_with(
    ///     ExecuteScript::new("initWidget()")
    ///         .auto_remove(false)
    /// ).await?;
    /// ```
    pub async fn execute_script_with(&mut self, script: ExecuteScript) -> Result<(), Y::Error> {
        self.yielder.yield_event(script.into_datastar_event()).await
    }

    /// Redirect the browser to a new URL.
    ///
    /// This is a convenience method that executes `window.location.href = url`.
    ///
    /// # Example
    ///
    /// ```rust,ignore
    /// sse.redirect("/dashboard").await?;
    /// ```
    pub async fn redirect(&mut self, url: impl Into<String>) -> Result<(), Y::Error> {
        let script = format!("window.location.href = '{}'", url.into());
        self.execute_script(script).await
    }

    /// Log a message to the browser console.
    ///
    /// This is a convenience method for debugging.
    ///
    /// # Example
    ///
    /// ```rust,ignore
    /// sse.console_log("Processing complete").await?;
    /// ```
    pub async fn console_log(&mut self, msg: impl Into<String>) -> Result<(), Y::Error> {
        let script = format!("console.log('{}')", msg.into());
        self.execute_script(script).await
    }

    /// Log an error to the browser console.
    ///
    /// # Example
    ///
    /// ```rust,ignore
    /// sse.console_error("Something went wrong").await?;
    /// ```
    pub async fn console_error(&mut self, msg: impl Into<String>) -> Result<(), Y::Error> {
        let script = format!("console.error('{}')", msg.into());
        self.execute_script(script).await
    }

    /// Send a raw [`DatastarEvent`].
    ///
    /// Use this for advanced use cases when you need full control over the event.
    pub async fn send_event(&mut self, event: DatastarEvent) -> Result<(), Y::Error> {
        self.yielder.yield_event(event).await
    }

    /// Get a mutable reference to the underlying yielder.
    ///
    /// This can be useful for advanced use cases where you need direct access
    /// to the yielder.
    pub fn yielder_mut(&mut self) -> &mut Y {
        &mut self.yielder
    }

    /// Consume self and return the underlying yielder.
    pub fn into_inner(self) -> Y {
        self.yielder
    }
}
