//! Procedural macros for the Hexeract messaging framework.
//!
//! Exposes the `#[handler]` attribute that generates `CommandHandler`,
//! `QueryHandler` or `NotificationHandler` implementations and submits
//! a `HandlerRegistration` entry to the `inventory` collector for
//! `MediatorBuilder::verify_handlers`.

extern crate proc_macro;

use proc_macro::TokenStream;

mod expand;
mod krate;
mod parse;

/// Attribute macro that wires a handler into the Hexeract registry.
///
/// # Syntax
///
/// ```text
/// #[handler(command)]
/// impl MyHandler {
///     async fn handle(&self, cmd: CreateUser, ctx: &HandlerContext) -> Result<UserId, MyError> { ... }
/// }
///
/// #[handler(query)]
/// async fn list_users(q: ListUsers, ctx: &HandlerContext) -> Result<Vec<User>, MyError> { ... }
///
/// #[handler(notification)]
/// async fn audit(n: Arc<UserCreated>, ctx: &HandlerContext) -> Result<(), MyError> { ... }
/// ```
///
/// # Example
///
/// A free function handler gets a generated unit struct named after the
/// function in `UpperCamelCase` with a `Handler` suffix, which is what the
/// mediator registers:
///
/// ```
/// use hexeract_core::{HandlerContext, HexeractError, Query};
/// use hexeract_macros::handler;
/// use hexeract_mediator::MediatorBuilder;
///
/// struct CountUsers;
///
/// impl Query for CountUsers {
///     type Output = u32;
/// }
///
/// #[handler(query)]
/// async fn count_users(_q: CountUsers, _ctx: &HandlerContext) -> Result<u32, HexeractError> {
///     Ok(3)
/// }
///
/// # #[tokio::main(flavor = "current_thread")]
/// # async fn main() -> Result<(), Box<dyn std::error::Error>> {
/// let mediator = MediatorBuilder::new()
///     .register_query_handler::<CountUsers, _>(CountUsersHandler)
///     .build()?;
///
/// assert_eq!(mediator.query(CountUsers).await?, 3);
/// # Ok(())
/// # }
/// ```
///
/// Notification handlers receive the notification shared as `Arc<N>`, since the
/// mediator broadcasts a single value to every registered handler.
///
/// The kind is mandatory and must be one of `command`, `query` or
/// `notification`. The macro generates the matching trait
/// implementation, plus a unit struct wrapper for the free function
/// variant, and submits a `HandlerRegistration` entry via
/// [`inventory::submit!`] for `MediatorBuilder::verify_handlers`.
///
/// [`inventory::submit!`]: https://docs.rs/inventory/latest/inventory/macro.submit.html
#[proc_macro_attribute]
pub fn handler(attr: TokenStream, item: TokenStream) -> TokenStream {
    match try_handler(attr.into(), item.into()) {
        Ok(tokens) => tokens.into(),
        Err(err) => err.to_compile_error().into(),
    }
}

fn try_handler(
    attr: proc_macro2::TokenStream,
    item: proc_macro2::TokenStream,
) -> syn::Result<proc_macro2::TokenStream> {
    let kind = parse::parse_kind(attr)?;
    let parsed = parse::parse_handler_item(kind, item)?;
    Ok(expand::expand(parsed))
}
