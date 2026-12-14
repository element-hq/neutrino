#![deny(clippy::unwrap_used)]
#![deny(clippy::expect_used)]
#![cfg_attr(test, allow(clippy::unwrap_used, clippy::expect_used))]

use std::{
    collections::{BTreeMap, HashMap},
    ops::ControlFlow,
    sync::{Arc, Mutex},
    time::{Duration, Instant},
};

use axum::{
    Json, Router,
    extract::{Query, State},
    http::{Method, StatusCode, Uri},
    response::IntoResponse,
    routing::{get, post, put},
};
use neutrino_ctl::{Command, Config, DEFAULT_DISPLAY_NAME, DiscoveryRegistry};
use neutrino_event::event_builder::EventBuilder;
use neutrino_event::{Event, EventPolicy, FormatError, RoomVersion};
use neutrino_room::CoreError;
use neutrino_room::provider::InMemoryStateProvider;
use neutrino_room::room_core::{Effect, RoomCore};
use neutrino_store::{IdentityStore, StorageBackend, WithStateProvider};
use ruma::api::client::sync::sync_events::msc4186;
use ruma::events::{AnyInitialStateEvent, AnyTimelineEvent, StateEventType};
use ruma::profile::ProfileFieldName;
use ruma::serde::Raw;
use ruma::{OwnedRoomId, OwnedUserId};
use serde::{Deserialize, Serialize};
use serde_json::{Value, json};
use tokio::net::TcpListener;
use tokio::sync::{mpsc, watch};
use tokio_util::sync::CancellationToken;
use tower_http::classify::ServerErrorsFailureClass;
use tower_http::trace::TraceLayer;
use tracing::{Span, error, info, info_span, warn};

mod federation;
mod legacy_sync;
mod membership;
mod messages;
mod read_state;
mod restricted;
mod room_event;
mod sliding_sync;
mod visibility;

#[cfg(feature = "multi-user-shim")]
mod multi_user;

use federation::client::{FederationClient, ReqwestFetcher};
pub use federation::keys::HttpKeyResolver;
use neutrino_engine::{
    FederationTransport, GroupTags, MissingEventsFetcher, RoomActorError, RoomRegistry,
};
use sliding_sync::{SyncError, SyncState};

/// The storage the HTTP layer runs on.
pub trait Store: StorageBackend + WithStateProvider + 'static {}

impl<T: StorageBackend + WithStateProvider + 'static> Store for T {}

struct App<S: Store> {
    store: Arc<S>,
    /// Per-room state-machine actors. CSAPI writes go through here so they
    /// are DAG-linked, auth-checked, and state-resolved.
    room_registry: Arc<RoomRegistry<S>>,
    /// In-process poke to the inbound staging worker. The `/send` handler sends
    /// the room id of each freshly-staged PDU; the worker spawns or wakes that
    /// room's drain task. Best-effort (`try_send`): a full buffer just means the
    /// worker is already aware the room has work. Dropping the owning `AppState`
    /// drops this sender, which shuts the worker down (see `neutrino_engine::worker`).
    /// INVARIANT: this is the *only* long-lived holder of the poke sender — the
    /// worker tasks must never hold a clone, or the channel would never close
    /// and the worker (plus its `store`/`registry` `Arc`s) would leak.
    worker_poke: mpsc::Sender<OwnedRoomId>,
    /// Peer fetcher for `get_missing_events`, shared with the inbound worker's
    /// gap-fill and the `/send` handler's anti-entropy reconciliation. The
    /// outbound sender pool is handed a clone too (see `serve`), so a healed
    /// link reconciles divergence from a transaction's forward-extremity
    /// exchange. Held behind a trait object so tests inject a deterministic stub.
    fetcher: Arc<dyn MissingEventsFetcher>,
    /// The outbound federation client every request to a peer goes through.
    fed_client: Arc<FederationClient>,
    /// Group tags, shared by the room actors and the outbound sender pool.
    group_tags: Arc<GroupTags>,
    sync_state: Arc<SyncState<S>>,
    keys: Option<Value>,
    /// Out-of-band peer discovery (BLE mesh): the host pushes the set of
    /// currently-visible peers here and the user-directory search handler reads
    /// it. Shared (`Arc`) so the host can hold a write handle while the router
    /// reads — see [`AppState::discovery`].
    discovery: Arc<DiscoveryRegistry>,
    /// Publishes the local user's display name whenever it changes (via `PUT
    /// /profile/.../displayname`), so the BLE transport can re-advertise it.
    /// `None` off the embedded path (dev binary / tests): nothing re-advertises.
    display_name_tx: Option<watch::Sender<String>>,
    /// The deployment's event policy (composed at the composition root): one
    /// value carrying the ingress admission mode, the signer for
    /// locally-authored events, and the room versions this build speaks.
    policy: EventPolicy,
    config: Config,
    /// Latching cancellation signal shared with long-polls and the outbound
    /// federation sender. Fired once by [`AppState::begin_shutdown`]; after
    /// that, every `cancelled().await` on any clone resolves immediately.
    shutdown: CancellationToken,
    /// "Kick" signal shared with the outbound sender's per-destination tasks.
    /// [`AppState::kick_backoff`] pulses it; each task watches a clone and, on a
    /// change, resets its retry backoff to base and retries immediately. The
    /// host pulses it (via `Command::KickBackoff`) when device connectivity is
    /// restored, so a destination that backed off while offline doesn't wait out
    /// a long backoff before reconnecting.
    ///
    /// Carries `()`: receivers only observe *that* it changed (via `changed()` /
    /// `borrow_and_update()`), never a value — `send_modify` always notifies, so
    /// a no-op mutation is a pulse.
    ///
    /// Why `watch` rather than the `shutdown` `CancellationToken` precedent
    /// above: a kick is a repeatable edge, not a one-shot latch. And unlike
    /// `Notify::notify_waiters`, `watch` *retains* a pulse that lands while a
    /// task is mid-send (between backoff sleeps), so it isn't lost. The store's
    /// `subscribe()` (`StreamPos`) watch can't carry it either: an offline task
    /// is parked in the delivery retry loop with PDUs still queued, not on that
    /// idle stream-position arm, so a position bump wouldn't reach it.
    kick_backoff: watch::Sender<()>,
    /// In-flight outbound federated joins, keyed by (room, user). The dance
    /// runs in a detached task; a client that times out and retries `/join`
    /// re-attaches to the running dance instead of restarting the handshake —
    /// over a slow link the send_join transfer outlives the client's HTTP
    /// timeout, and a restart discards the transfer's progress while its
    /// retransmissions keep competing for the link. See `federation::join`.
    joins: HashMap<(OwnedRoomId, OwnedUserId), federation::join::JoinWatch>,
    /// Testing-only access-token → user map (multi-user shim). See
    /// `multi_user`. Absent from the production single-user build.
    #[cfg(feature = "multi-user-shim")]
    user_tokens: Arc<Mutex<multi_user::UserTokens>>,
}

pub struct AppState<S: Store>(Arc<Mutex<App<S>>>);

impl<S: Store> Clone for AppState<S> {
    fn clone(&self) -> Self {
        Self(self.0.clone())
    }
}

/// Lock `App`, recovering from `PoisonError` by taking the inner value.
/// `App`'s fields hold no invariants that can be broken by a panic
/// mid-write (each field is independently meaningful), so the poison
/// flag carries no useful signal — `.unwrap()` would crash every
/// subsequent request once any handler ever panicked under the lock.
fn lock_app<S: Store>(state: &AppState<S>) -> std::sync::MutexGuard<'_, App<S>> {
    state.0.lock().unwrap_or_else(|e| e.into_inner())
}

/// Per-request caller identity. Yields the authenticated user.
///
/// - feature `multi-user-shim` ON: resolves `Authorization: Bearer <token>`
///   against the in-memory token map; 401 on missing/unknown.
/// - feature OFF: ignores any token and yields the single configured user
///   (`config.user_id()`).
pub struct AuthUser(pub OwnedUserId);

impl<S: Store> axum::extract::FromRequestParts<AppState<S>> for AuthUser {
    type Rejection = axum::response::Response;

    #[cfg(feature = "multi-user-shim")]
    async fn from_request_parts(
        parts: &mut axum::http::request::Parts,
        state: &AppState<S>,
    ) -> Result<Self, Self::Rejection> {
        let tokens = lock_app(state).user_tokens.clone();
        match multi_user::resolve(&parts.headers, &tokens) {
            Ok(user) => Ok(AuthUser(user)),
            Err(multi_user::TokenError::Missing) => Err(error_response(
                StatusCode::UNAUTHORIZED,
                "M_MISSING_TOKEN",
                "Missing access token",
            )),
            Err(multi_user::TokenError::Unknown) => Err(error_response(
                StatusCode::UNAUTHORIZED,
                "M_UNKNOWN_TOKEN",
                "Unrecognised access token",
            )),
        }
    }

    #[cfg(not(feature = "multi-user-shim"))]
    async fn from_request_parts(
        _parts: &mut axum::http::request::Parts,
        state: &AppState<S>,
    ) -> Result<Self, Self::Rejection> {
        let user_id = lock_app(state).config.user_id();
        match user_id.parse() {
            Ok(u) => Ok(AuthUser(u)),
            Err(e) => Err(error_response(
                StatusCode::INTERNAL_SERVER_ERROR,
                "M_UNKNOWN",
                &e.to_string(),
            )),
        }
    }
}

/// Errors `router` / `serve` can surface.
#[derive(Debug, thiserror::Error)]
pub enum StartupError {
    #[error("startup i/o error: {0}")]
    Io(#[from] std::io::Error),
    #[error("invalid federation_proxy: {0}")]
    InvalidFederationProxy(String),
    #[error("neutrino-lb: {0}")]
    Lb(#[from] neutrino_lb::transport::WireError),
    #[error("neutrino-lb ingress stopped unexpectedly")]
    LbStopped,
}

impl<S: Store> AppState<S> {
    /// Validate `Config` fields that must be well-formed before serving. A
    /// configured federation proxy must parse as a proxy URL — bail at startup
    /// rather than silently falling back to direct federation.
    fn validate_config(config: &Config) -> Result<(), StartupError> {
        if let Some(url) = config.federation_proxy.as_deref() {
            reqwest::Proxy::all(url)
                .map_err(|e| StartupError::InvalidFederationProxy(format!("{url}: {e}")))?;
        }
        Ok(())
    }

    /// Build an `AppState` around an already-open store, with an empty
    /// discovery registry and a trusted-network event policy.
    pub(crate) fn from_store(config: Config, store: Arc<S>) -> Self {
        Self::from_store_with_discovery(
            config,
            store,
            Arc::new(DiscoveryRegistry::new()),
            EventPolicy::trusted_network(),
            None,
        )
    }

    /// Like [`AppState::from_store`] but with a caller-owned discovery registry,
    /// event policy and lb egress. The production path ([`serve`]) injects the
    /// registry the host holds a write handle to (so its BLE-discovery callback
    /// and the router read the same set); [`from_store`] passes a fresh empty
    /// one (and [`EventPolicy::trusted_network()`]) for tests/the dev binary.
    pub(crate) fn from_store_with_discovery(
        config: Config,
        store: Arc<S>,
        discovery: Arc<DiscoveryRegistry>,
        policy: EventPolicy,
        egress: Option<neutrino_lb::Egress>,
    ) -> Self {
        let client = Arc::new(
            FederationClient::new(
                config.server_name.clone(),
                config.federation_proxy.as_deref(),
            )
            .with_signer(policy.signer().cloned())
            .with_egress(egress),
        );
        let fetcher: Arc<dyn MissingEventsFetcher> = Arc::new(ReqwestFetcher::new(client.clone()));
        Self::from_store_with_fetcher(config, store, client, fetcher, discovery, policy)
    }

    /// Like [`AppState::from_store`] but with an explicit federation client,
    /// gap-fill `fetcher` and discovery registry. The federation gap-fill tests
    /// inject a deterministic stub fetcher here instead of the reqwest client
    /// (which would otherwise reach the network).
    fn from_store_with_fetcher(
        config: Config,
        store: Arc<S>,
        fed_client: Arc<FederationClient>,
        fetcher: Arc<dyn MissingEventsFetcher>,
        discovery: Arc<DiscoveryRegistry>,
        policy: EventPolicy,
    ) -> Self {
        let shutdown = CancellationToken::new();
        let mut sync_state = SyncState::new(store.clone(), shutdown.clone());
        sync_state.delivery_receipts = config.delivery_receipts;
        let sync_state = Arc::new(sync_state);
        let group_tags = Arc::new(GroupTags::new(fed_client.supports_groups()));
        let room_registry = Arc::new(RoomRegistry::new(
            store.clone(),
            config.server_name.clone(),
            policy.clone(),
            group_tags.clone(),
        ));
        // Spawn the inbound staging worker bound to this store/registry/fetcher.
        // It runs wherever the router does (production `serve` and the e2e
        // tests), enumerates any leftover staged rows on startup, and stops when
        // this `AppState` is dropped (the `worker_poke` sender drops with it).
        let worker_poke = neutrino_engine::worker::spawn(
            store.clone(),
            room_registry.clone(),
            fetcher.clone(),
            policy.clone(),
        );
        // Receivers are taken later via `subscribe_kick` (one per destination
        // task); the initial receiver is dropped — `send_modify` notifies any
        // live receivers and is a no-op when there are none.
        let (kick_backoff, _) = watch::channel(());
        let app = App {
            store,
            room_registry,
            worker_poke,
            fetcher,
            fed_client,
            group_tags,
            sync_state,
            keys: None,
            discovery,
            display_name_tx: None,
            policy,
            config,
            shutdown,
            kick_backoff,
            joins: HashMap::new(),
            #[cfg(feature = "multi-user-shim")]
            user_tokens: Arc::new(Mutex::new(multi_user::UserTokens::new())),
        };
        AppState(Arc::new(Mutex::new(app)))
    }

    /// The shared storage handle. Used by `serve` to wire the outbound
    /// federation sender pool to the same store the router serves from.
    fn store(&self) -> Arc<S> {
        lock_app(self).store.clone()
    }

    /// The shared out-of-band discovery registry. The host writes the visible
    /// peer set through this handle (via the FFI); the user-directory search
    /// handler reads it.
    pub fn discovery(&self) -> Arc<DiscoveryRegistry> {
        lock_app(self).discovery.clone()
    }

    /// The deployment-wide event policy, shared by every federation-ingress
    /// path and every event-authoring site.
    fn policy(&self) -> EventPolicy {
        lock_app(self).policy.clone()
    }

    /// The local event signer (`None` on a trusted network) — derived from
    /// the same policy value the ingress admission uses.
    fn signer(&self) -> Option<Arc<neutrino_event::EventSigner>> {
        lock_app(self).policy.signer().cloned()
    }

    /// The shared `get_missing_events` fetcher, for the outbound sender pool's
    /// anti-entropy reconciliation (a peer's forward extremities arrive on a
    /// transaction *response*, which the sender — not a handler — processes).
    fn fetcher(&self) -> Arc<dyn MissingEventsFetcher> {
        lock_app(self).fetcher.clone()
    }

    /// A clone of the inbound worker poke, for the outbound sender pool: after
    /// reconciliation stages fetched events it pokes the worker to apply them.
    fn worker_poke(&self) -> mpsc::Sender<OwnedRoomId> {
        lock_app(self).worker_poke.clone()
    }

    /// The group tags the room actors write, for the outbound sender pool.
    fn group_tags(&self) -> Arc<GroupTags> {
        lock_app(self).group_tags.clone()
    }

    /// The configured cap on concurrent outbound federation transactions.
    fn outbound_concurrency(&self) -> usize {
        lock_app(self).config.outbound_concurrency
    }

    /// The shared outbound federation client.
    fn fed_client(&self) -> Arc<FederationClient> {
        lock_app(self).fed_client.clone()
    }

    /// The configured startup jitter for the outbound sender pool.
    fn startup_jitter(&self) -> Duration {
        lock_app(self).config.startup_jitter
    }

    /// Signal every shutdown-aware subsystem (long-polls, the outbound federation
    /// sender) to wind down. Idempotent (`CancellationToken::cancel` is a no-op
    /// once already cancelled, and takes `&self`). Called by the command dispatcher
    /// on the terminal command or when the last `NeutrinoHandle` is dropped.
    fn begin_shutdown(&self) {
        lock_app(self).shutdown.cancel();
    }

    /// A clone of the shutdown token, for a subsystem spawned from `serve`.
    /// Every clone shares one cancellation state, so a later `begin_shutdown`
    /// is observed by all of them via `cancelled().await`.
    fn subscribe_shutdown(&self) -> CancellationToken {
        lock_app(self).shutdown.clone()
    }

    /// Reset every outbound destination's retry backoff to base and retry now,
    /// by pulsing the shared kick signal. Idempotent in effect: each
    /// destination task collapses any number of bumps into a single reset.
    /// Called by the command dispatcher on `Command::KickBackoff`.
    fn kick_backoff(&self) {
        // `send_modify` always notifies, even on a no-op mutation, and never
        // errors on zero receivers (vs `send`). A destination spawned later
        // baselines at the current version in `run_destination`, so only a pulse
        // after it subscribes interrupts its backoff — which is correct, since a
        // fresh task is already at base.
        lock_app(self).kick_backoff.send_modify(|_| {});
    }

    /// Replace one host-owned profile field's values. Entries whose user id or
    /// JSON value does not parse are dropped.
    fn replace_host_profile_field(&self, field: String, values: HashMap<String, String>) {
        let field = ProfileFieldName::from(field);
        let values: sliding_sync::FieldValues = values
            .into_iter()
            .filter_map(|(user, value)| {
                match (user.parse::<OwnedUserId>(), serde_json::from_str(&value)) {
                    (Ok(user), Ok(value)) => Some((user, value)),
                    _ => {
                        warn!(%field, %user, "host profile field: unparsable entry dropped");
                        None
                    }
                }
            })
            .collect();
        lock_app(self)
            .sync_state
            .host_profiles
            .send_if_modified(|profiles| {
                if profiles.get(&field) == Some(&values) {
                    return false;
                }
                profiles.insert(field, values);
                true
            });
    }

    /// A clone of the kick signal receiver, for a sender task spawned from
    /// `serve`. Mirrors [`AppState::subscribe_shutdown`].
    fn subscribe_kick(&self) -> watch::Receiver<()> {
        lock_app(self).kick_backoff.subscribe()
    }
}

// The composition seam: every parameter is one injected policy/handle from the
// entrypoint, and bundling them into a struct would just move the list.
#[allow(clippy::too_many_arguments)]
pub async fn serve<S: Store>(
    listener: TcpListener,
    config: Config,
    store: Arc<S>,
    commands: mpsc::UnboundedReceiver<Command>,
    // Out-of-band peer discovery registry. The embedding host holds a clone and
    // pushes the visible peer set into it; the user-directory search handler
    // reads it. Non-embedded callers (the dev binary / e2e tests) pass a fresh
    // empty one — discovery is a no-op without the BLE side channel.
    discovery: Arc<DiscoveryRegistry>,
    // Publishes the local display name on change so the BLE transport can
    // re-advertise. `None` off the embedded path (no BLE advert to update).
    display_name_tx: Option<watch::Sender<String>>,
    // The event policy, composed by the composition root from the app's
    // `trusted_network` config and the medium's declared room version: one
    // value carrying the ingress admission mode, the local signer, and the
    // room versions this build speaks.
    policy: EventPolicy,
    // Runs federation over `neutrino-lb` in-process when `Some`: the halves
    // `neutrino_lb::start` returns.
    lb: Option<(neutrino_lb::Egress, neutrino_lb::Ingress)>,
) -> Result<(), StartupError> {
    // The caller (the entrypoint) opens the store, resolves the server identity
    // from it, and hands the live handle in — so we build state around it rather
    // than re-opening the same DB.
    AppState::<S>::validate_config(&config)?;
    let (egress, ingress) = lb.unzip();
    let state = AppState::from_store_with_discovery(config, store, discovery, policy, egress);
    lock_app(&state).display_name_tx = display_name_tx;
    // Start draining the federation outbox before serving. Outbox rows survive
    // restarts, so this is also the "retry on restart" path — startup
    // enumeration resumes delivery of anything left undelivered.
    let sender_task = neutrino_engine::sender::spawn(
        state.store(),
        state.fed_client(),
        state.group_tags(),
        state.outbound_concurrency(),
        state.startup_jitter(),
        state.subscribe_shutdown(),
        state.subscribe_kick(),
        state.fetcher(),
        state.policy(),
        state.worker_poke(),
    );
    let router = build_router(&state);
    let federation = federation_router(&state);
    let shutdown = state.subscribe_shutdown();
    // `dispatch` resolves on a terminal command or when every sender is dropped,
    // which drives axum's graceful shutdown — in-flight requests drain first.
    // `state` is threaded in so server-directed commands can act on internals.
    let server = async {
        axum::serve(listener, router)
            .with_graceful_shutdown(dispatch(commands, state))
            .await
            .map_err(StartupError::Io)
    };
    let lb = async {
        match ingress {
            Some(ingress) => Ok(ingress.serve(federation, shutdown.clone()).await?),
            None => {
                shutdown.cancelled().await;
                Ok(())
            }
        }
    };
    tokio::pin!(server, lb);
    let served = tokio::select! {
        r = &mut server => {
            shutdown.cancel();
            r.and(lb.await)
        }
        // The ingress runs until `shutdown`, so returning first means it
        // stopped on its own — always a failure, which takes the homeserver
        // down with it.
        r = &mut lb => if shutdown.is_cancelled() {
            r.and(server.await)
        } else {
            match &r {
                Ok(()) => error!("neutrino-lb ingress returned unexpectedly; stopping homeserver"),
                Err(e) => error!(error = %e, "neutrino-lb ingress failed; stopping homeserver"),
            }
            r.and(Err(StartupError::LbStopped))
        }
    };
    // Stop everything left running, then await the sender supervisor to
    // confirm teardown.
    shutdown.cancel();
    let _ = sender_task.await;
    served
}

/// Dispatch out-of-band control commands until a terminal one (`Shutdown`)
/// arrives, or until every sender is dropped — the embedding host released the
/// last `NeutrinoHandle`. Resolving this future is what triggers the server's
/// graceful shutdown in [`serve`].
///
/// This is the permanent home for command handling: a server-directed command
/// (e.g. `Command::KickBackoff`, which resets the federation sender's backoff)
/// acts on internals reachable only from inside `serve`, and is added as one
/// more arm in [`handle`] returning [`ControlFlow::Continue`] to keep the loop
/// running. `state` is the handle to those internals — every *terminal* command
/// fires the shutdown token before returning.
async fn dispatch<S: Store>(mut commands: mpsc::UnboundedReceiver<Command>, state: AppState<S>) {
    while let Some(command) = commands.recv().await {
        if handle(command, &state).is_break() {
            return; // Shutdown already signalled inside handle
        }
    }
    // Channel closed: last NeutrinoHandle dropped — treat as a shutdown request.
    state.begin_shutdown();
}

/// Apply a single control command, returning whether the dispatch loop should
/// stop ([`ControlFlow::Break`]) or keep running ([`ControlFlow::Continue`]).
/// Splitting this out of [`dispatch`] keeps per-command behaviour
/// unit-testable, and the `Continue` path is what makes the loop a genuine loop.
fn handle<S: Store>(command: Command, state: &AppState<S>) -> ControlFlow<()> {
    match command {
        Command::Shutdown => {
            state.begin_shutdown();
            ControlFlow::Break(())
        }
        // Non-terminal: kick the outbound sender's backoff and keep dispatching.
        // Must NOT fire the shutdown token (that would end `serve`).
        Command::KickBackoff => {
            state.kick_backoff();
            ControlFlow::Continue(())
        }
        Command::ReplaceProfileField { field, values } => {
            state.replace_host_profile_field(field, values);
            ControlFlow::Continue(())
        }
    }
}

/// The router over an already-open store, with an empty discovery registry
/// and a trusted-network event policy.
pub async fn router<S: Store>(config: Config, store: Arc<S>) -> Result<Router, StartupError> {
    AppState::<S>::validate_config(&config)?;
    Ok(build_router(&AppState::from_store(config, store)))
}

/// Test-only constructor that mounts the same router over an externally-
/// provided store. Used by `src/federation/tests.rs` to seed events
/// via the `StorageBackend` trait directly before the HTTP layer observes
/// them — the DAG-walk tests need arbitrary chain/gap shapes that are
/// simplest to construct through the trait rather than via the CSAPI write
/// path.
#[cfg(test)]
pub(crate) fn router_with_store<S: Store>(config: Config, store: Arc<S>) -> Router {
    let state = AppState::from_store(config, store);
    build_router(&state)
}

/// Like [`router_with_store`] but with an injected gap-fill `fetcher`. The
/// inbound `/send` gap-fill tests use this to supply a deterministic
/// [`MissingEventsFetcher`] stub (the default reqwest fetcher would reach the
/// network for an unreachable test `origin`).
#[cfg(test)]
pub(crate) fn router_with_store_and_fetcher<S: Store>(
    config: Config,
    store: Arc<S>,
    fetcher: Arc<dyn MissingEventsFetcher>,
) -> Router {
    let client = Arc::new(FederationClient::new(
        config.server_name.clone(),
        config.federation_proxy.as_deref(),
    ));
    let state = AppState::from_store_with_fetcher(
        config,
        store,
        client,
        fetcher,
        Arc::new(DiscoveryRegistry::new()),
        EventPolicy::trusted_network(),
    );
    build_router(&state)
}

fn build_router<S: Store>(state: &AppState<S>) -> Router {
    with_request_logging(client_routes().merge(federation_routes()), state)
}

/// The routes peers reach through lb's ingress.
fn federation_router<S: Store>(state: &AppState<S>) -> Router {
    with_request_logging(federation_routes(), state)
}

fn client_routes<S: Store>() -> Router<AppState<S>> {
    Router::new()
        .route("/", get(root))
        .route("/_matrix/client/versions", get(versions))
        .route("/_matrix/key/v2/server", get(server_keys))
        .route(
            "/_matrix/client/{version}/login",
            get(get_login).post(post_login),
        )
        .route("/_matrix/client/{version}/register", post(post_register))
        .route(
            "/_matrix/client/unstable/org.matrix.simplified_msc3575/sync",
            post(sync),
        )
        .route("/_matrix/client/v3/sync", get(legacy_sync::handle))
        .route("/_matrix/client/v3/keys/query", post(keys_query))
        .route("/_matrix/client/v3/keys/upload", post(keys_upload))
        .route(
            "/_matrix/client/v3/keys/device_signing/upload",
            post(device_signing_upload),
        )
        .route(
            "/_matrix/client/v3/keys/signatures/upload",
            post(signatures_upload),
        )
        .route("/_matrix/client/v3/profile/{user_id}", get(profile))
        .route(
            "/_matrix/client/v3/profile/{user_id}/displayname",
            get(get_display_name).put(put_display_name),
        )
        .route(
            "/_matrix/client/v3/profile/{user_id}/avatar_url",
            put(put_avatar_url),
        )
        .route(
            "/_matrix/client/v3/user_directory/search",
            post(user_directory_search),
        )
        .route(
            "/_matrix/client/v3/user/{user_id}/account_data/{account_data_type}",
            get(get_account_data),
        )
        .route("/_matrix/client/v3/room_keys/version", get(get_room_keys))
        .route("/_matrix/client/v3/createRoom", post(create_room))
        .route("/_matrix/client/v3/rooms/{room_id}/members", get(members))
        .route(
            "/_matrix/client/v3/rooms/{room_id}/messages",
            get(messages::get_messages),
        )
        .route(
            "/_matrix/client/r0/rooms/{room_id}/messages",
            get(messages::get_messages),
        )
        .route(
            "/_matrix/client/v3/rooms/{room_id}/event/{event_id}",
            get(room_event::get_event),
        )
        .route(
            "/_matrix/client/v3/rooms/{room_id}/send/{type}/{msg_id}",
            put(put_event),
        )
        .route(
            "/_matrix/client/v3/rooms/{room_id}/state",
            get(get_state_all),
        )
        .route(
            "/_matrix/client/v3/rooms/{room_id}/state/{type}/{state_key}",
            put(put_state).get(get_state_event),
        )
        .route(
            "/_matrix/client/v3/rooms/{room_id}/state/{type}",
            put(put_state_empty_key).get(get_state_event_empty_key),
        )
        // Empty state key may be sent with a trailing slash; the spec marks it
        // optional ("when an empty string, the trailing slash on this endpoint
        // is optional"), and clients (e.g. Complement setting power_levels) use
        // it. axum treats `…/state/{type}/` as a path distinct from
        // `…/state/{type}`, so it needs its own route.
        .route(
            "/_matrix/client/v3/rooms/{room_id}/state/{type}/",
            put(put_state_empty_key).get(get_state_event_empty_key),
        )
        .route(
            "/_matrix/client/v3/rooms/{room_id}/join",
            post(membership::join),
        )
        .route(
            "/_matrix/client/v3/join/{room_id_or_alias}",
            post(membership::join_by_id_or_alias),
        )
        .route(
            "/_matrix/client/v3/rooms/{room_id}/leave",
            post(membership::leave),
        )
        .route(
            "/_matrix/client/v3/knock/{room_id_or_alias}",
            post(membership::knock),
        )
        .route(
            "/_matrix/client/v3/rooms/{room_id}/invite",
            post(membership::invite),
        )
        .route(
            "/_matrix/client/v3/rooms/{room_id}/kick",
            post(membership::kick),
        )
        .route(
            "/_matrix/client/v3/rooms/{room_id}/ban",
            post(membership::ban),
        )
        .route(
            "/_matrix/client/v3/rooms/{room_id}/unban",
            post(membership::unban),
        )
        .route(
            "/_matrix/client/v3/rooms/{room_id}/receipt/{receipt_type}/{event_id}",
            post(read_state::post_receipt),
        )
        .route(
            "/_matrix/client/v3/rooms/{room_id}/read_markers",
            post(read_state::post_read_markers),
        )
        .route(
            "/_matrix/client/v3/user/{user_id}/rooms/{room_id}/account_data/{type}",
            put(read_state::put_room_account_data),
        )
        .route("/_matrix/client/v3/pushers/set", post(pushers_set))
        .route("/_matrix/client/v3/capabilities", get(get_capabilities))
        .route(
            "/_matrix/client/v3/directory/list/room/{room_id}",
            get(get_room_visibility).put(put_room_visibility),
        )
}

fn federation_routes<S: Store>() -> Router<AppState<S>> {
    Router::new()
        .route(
            "/_matrix/federation/v1/get_missing_events/{room_id}",
            post(federation::get_missing_events::handle),
        )
        .route(
            "/_matrix/federation/v1/send/{txn_id}",
            put(federation::send::handle),
        )
        .route(
            "/_matrix/federation/v1/backfill/{room_id}",
            get(federation::backfill::handle),
        )
        .route(
            "/_matrix/federation/v1/make_join/{room_id}/{user_id}",
            get(federation::make_join::handle),
        )
        .route(
            "/_matrix/federation/v2/send_join/{room_id}/{event_id}",
            put(federation::send_join::handle),
        )
        .route(
            "/_matrix/federation/v2/invite/{room_id}/{event_id}",
            put(federation::invite::handle),
        )
        .route(
            "/_matrix/federation/v1/make_leave/{room_id}/{user_id}",
            get(federation::make_leave::handle),
        )
        .route(
            "/_matrix/federation/v1/make_knock/{room_id}/{user_id}",
            get(federation::make_knock::handle),
        )
        .route(
            "/_matrix/federation/v1/send_knock/{room_id}/{event_id}",
            put(federation::send_knock::handle),
        )
        .route(
            "/_matrix/federation/v2/send_leave/{room_id}/{event_id}",
            put(federation::send_leave::handle),
        )
}

fn with_request_logging<S: Store>(routes: Router<AppState<S>>, state: &AppState<S>) -> Router {
    routes
        .fallback(default_fallback)
        // Log one INFO line per request (method + path) and one per response
        // (status + latency), with 5xx surfaced at ERROR. We emit these under our
        // own `neutrino_http` target (rather than `tower_http`) so they sit
        // alongside the rest of the crate's logs under the `neutrino_http=info`
        // env-filter (see `neutrino-main::platform`).
        .layer(
            TraceLayer::new_for_http()
                .make_span_with(|request: &axum::extract::Request| {
                    info_span!(
                        target: "neutrino_http",
                        "request",
                        method = %request.method(),
                        uri = %request.uri(),
                    )
                })
                .on_request(|_request: &axum::extract::Request, _span: &Span| {
                    info!(target: "neutrino_http", "started processing request");
                })
                .on_response(
                    |response: &axum::response::Response, latency: Duration, _span: &Span| {
                        info!(
                            target: "neutrino_http",
                            status = response.status().as_u16(),
                            latency = ?latency,
                            "finished processing request",
                        );
                    },
                )
                .on_failure(
                    |error: ServerErrorsFailureClass, latency: Duration, _span: &Span| {
                        error!(
                            target: "neutrino_http",
                            %error,
                            latency = ?latency,
                            "response failed",
                        );
                    },
                ),
        )
        // Outermost: log requests whose handler future is dropped before a
        // response is written (client hung up — routine for /sync long-polls
        // aborted when the client stops its sync loop). `TraceLayer` above
        // only logs written responses, so without this an aborted long-poll
        // leaves a dangling "started processing request" line that is
        // indistinguishable from a hung handler.
        .layer(axum::middleware::from_fn(log_aborted_requests))
        // `AppState` is `Arc`-backed; this clone is the router's instance, the
        // caller keeps the other (e.g. `serve` hands its instance to `dispatch`).
        .with_state(state.clone())
}

async fn log_aborted_requests(
    request: axum::extract::Request,
    next: axum::middleware::Next,
) -> axum::response::Response {
    let mut guard = AbortLogGuard {
        method: request.method().clone(),
        uri: request.uri().clone(),
        start: Instant::now(),
        completed: false,
    };
    let response = next.run(request).await;
    guard.completed = true;
    response
}

/// Armed for the lifetime of a request; fires from `Drop` iff the response
/// never completed, which only happens when the request future is dropped
/// (client disconnected). Captures method/uri itself because the drop runs
/// outside the `TraceLayer` request span.
struct AbortLogGuard {
    method: Method,
    uri: Uri,
    start: Instant,
    completed: bool,
}

impl Drop for AbortLogGuard {
    fn drop(&mut self) {
        if !self.completed {
            info!(
                target: "neutrino_http",
                method = %self.method,
                uri = %self.uri,
                latency = ?self.start.elapsed(),
                "request aborted by client before a response was written",
            );
        }
    }
}

async fn root() -> &'static str {
    "Hello, World!"
}

/// # `GET /_matrix/client/versions`
///
/// Lists the spec versions and unstable features this server supports.
async fn versions() -> Json<Value> {
    Json(json!({
        "unstable_features": {
            "org.matrix.simplified_msc3575": true,
            "org.matrix.msc4222": true,
        },
        "versions": ["v1.16"]
    }))
}

/// # `GET /_matrix/key/v2/server`
///
/// Returns this server's signing key, as signed JSON (spec §"Retrieving server
/// keys"). Only meaningful on a signed deployment (`trusted_network = false`): a
/// trusted network has no signing keys at all, so the endpoint answers 404 there.
/// No rotation mechanics — the key IS the node identity, `old_verify_keys` is
/// permanently empty, and `valid_until_ts` is a rolling window that only paces
/// peer re-fetches.
async fn server_keys<S: Store>(state: State<AppState<S>>) -> axum::response::Response {
    let (signer, server_name) = {
        let app = lock_app(&state.0);
        (app.policy.signer().cloned(), app.config.server_name.clone())
    };
    let Some(signer) = signer else {
        return error_response(
            StatusCode::NOT_FOUND,
            "M_NOT_FOUND",
            "this deployment runs on a trusted network and has no signing keys",
        );
    };
    // 30 days: far enough that node-id peers (who never fetch) are unaffected
    // and DNS-named peers re-fetch at a lazy cadence.
    const VALIDITY_WINDOW_MS: u64 = 30 * 24 * 60 * 60 * 1000;
    let response = json!({
        "server_name": server_name,
        "valid_until_ts": neutrino_event::now_ms() + VALIDITY_WINDOW_MS,
        "verify_keys": {
            neutrino_event::SIGNING_KEY_ID: {
                "key": neutrino_event::event_id::b64_unpadded(&signer.public_key()),
            }
        },
        "old_verify_keys": {},
    });
    // Sign the response (appendices "Signing JSON"). The value tree above is
    // canonical-JSON-safe by construction (strings + ints only), so the
    // conversion cannot fail; refuse loudly rather than serve unsigned keys
    // if that invariant is ever broken.
    let Ok(ruma::CanonicalJsonValue::Object(mut obj)) =
        ruma::CanonicalJsonValue::try_from(response)
    else {
        return error_response(
            StatusCode::INTERNAL_SERVER_ERROR,
            "M_UNKNOWN",
            "key response is not canonical JSON",
        );
    };
    signer.sign_json(&mut obj);
    (StatusCode::OK, Json(obj)).into_response()
}

/// # `GET /_matrix/client/{version}/login`
///
/// Lists the supported login flows.
async fn get_login() -> Json<Value> {
    Json(json!({
        "flows": [
            {
                "type": "m.login.password"
            }
        ],
    }))
}

/// # `POST /_matrix/client/{version}/register`
///
/// Stub registration: a request without `auth` starts an `m.login.dummy`
/// user-interactive auth flow; completing it returns an access token.
async fn post_register<S: Store>(
    state: State<AppState<S>>,
    body: Json<Value>,
) -> (StatusCode, Json<Value>) {
    // No `auth` block — initiate UIA so the client knows which flows to attempt.
    if body.0.get("auth").is_none() {
        return (
            StatusCode::UNAUTHORIZED,
            Json(json!({
                "flows": [{"stages": ["m.login.dummy"]}],
                "params": {},
                "session": "neutrino-register-session",
            })),
        );
    }

    let device_id = body
        .0
        .pointer("/device_id")
        .and_then(|v| v.as_str())
        .unwrap_or("DEVICEID")
        .to_string();

    #[cfg(feature = "multi-user-shim")]
    {
        let (tokens, server_name, default_user_id) = {
            let app = lock_app(&state.0);
            (
                app.user_tokens.clone(),
                app.config.server_name.clone(),
                app.config.user_id(),
            )
        };
        // The UIA flow is stateless — this shim stores no per-session state, so
        // the client must resend `username` on the auth-completion request (as
        // Complement does); absent here, `provision` falls back to the default
        // user. `localpart_of` lets a full MXID through too, matching `/login`.
        let requested = body
            .0
            .pointer("/username")
            .and_then(|v| v.as_str())
            .map(localpart_of);
        match multi_user::provision(
            &tokens,
            &server_name,
            &default_user_id,
            requested.as_deref(),
        ) {
            Ok((user_id, token)) => (
                StatusCode::OK,
                Json(json!({
                    "user_id": user_id,
                    "access_token": token,
                    "home_server": server_name,
                    "device_id": device_id,
                })),
            ),
            Err(e) => (
                StatusCode::BAD_REQUEST,
                Json(json!({ "errcode": "M_INVALID_USERNAME", "error": e })),
            ),
        }
    }

    #[cfg(not(feature = "multi-user-shim"))]
    {
        let app = lock_app(&state.0);
        (
            StatusCode::OK,
            Json(json!({
                "user_id": app.config.user_id(),
                "access_token": "syt_1234567890abcdef",
                "home_server": app.config.server_name,
                "device_id": device_id,
            })),
        )
    }
}

/// # `POST /_matrix/client/{version}/login`
///
/// Stub login: returns an access token without checking credentials.
async fn post_login<S: Store>(
    state: State<AppState<S>>,
    #[cfg(feature = "multi-user-shim")] body: Json<Value>,
) -> (StatusCode, Json<Value>) {
    info!("Logged in");

    #[cfg(feature = "multi-user-shim")]
    {
        let (tokens, server_name, default_user_id) = {
            let app = lock_app(&state.0);
            (
                app.user_tokens.clone(),
                app.config.server_name.clone(),
                app.config.user_id(),
            )
        };
        let requested = body
            .0
            .pointer("/identifier/user")
            .or_else(|| body.0.pointer("/user"))
            .and_then(|v| v.as_str())
            .map(localpart_of);
        match multi_user::provision(
            &tokens,
            &server_name,
            &default_user_id,
            requested.as_deref(),
        ) {
            Ok((user_id, token)) => (
                StatusCode::OK,
                Json(json!({
                    "user_id": user_id,
                    "access_token": token,
                    "home_server": server_name,
                    "device_id": "DEVICEID",
                })),
            ),
            // Mirror `/register`: a malformed identifier is a 400, not a 200
            // carrying a token that was never inserted into the map (which would
            // then 401 on the very next authenticated request).
            Err(e) => (
                StatusCode::BAD_REQUEST,
                Json(json!({ "errcode": "M_INVALID_USERNAME", "error": e })),
            ),
        }
    }

    #[cfg(not(feature = "multi-user-shim"))]
    {
        let app = lock_app(&state.0);
        (
            StatusCode::OK,
            Json(json!({
                "user_id": app.config.user_id(),
                "access_token": "syt_1234567890abcdef",
                "home_server": app.config.server_name,
                "device_id": "DEVICEID",
            })),
        )
    }
}

/// # `POST /_matrix/client/unstable/org.matrix.simplified_msc3575/sync`
///
/// MSC4186 sliding sync. The actual work is in `sliding_sync::handle`; this
/// wrapper handles the HTTP/JSON edge:
/// - assembles a `msc4186::Request` from the JSON body plus query string (`pos`,
///   `timeout` live on the URL per ruma's annotations);
/// - clones the `Arc<SyncState>` out from under the std-mutex'd `AppState`
///   so we don't hold a `!Send` lock across `.await`;
/// - maps `SyncError` to the spec's HTTP / errcode shape.
async fn sync<S: Store>(
    state: State<AppState<S>>,
    AuthUser(user_id): AuthUser,
    query: Query<HashMap<String, String>>,
    body: Json<Value>,
) -> axum::response::Response {
    let body_value = body.0;
    let sync_state = lock_app(&state.0).sync_state.clone();

    info!(
        %user_id,
        query = %serde_json::to_string(&query.0).unwrap_or_default(),
        body = %body_value,
        "sync request"
    );

    let req = match build_sync_request(&query.0, body_value) {
        Ok(r) => r,
        Err(e) => return error_response(StatusCode::BAD_REQUEST, "M_BAD_JSON", &e.to_string()),
    };

    // Identifying fields for the backstop diagnostic, captured before `req`
    // is moved into `handle`.
    let pos = query.0.get("pos").cloned();
    let conn_id = req.conn_id.clone().unwrap_or_default();

    // Wrap the handler in an absolute backstop deadline. A healthy long-poll
    // returns well within `BACKSTOP_TIMEOUT`; if it doesn't, the handler is
    // wedged (see the const's doc). The outer timer's
    // waker is registered with the time driver independently of any inner
    // await, so it fires even when the inner wakers are lost; on fire we drop
    // `handle` (which frees the conn lock) and return a retryable error rather
    // than hang the client's serial sync loop forever.
    let handled = tokio::time::timeout(
        sliding_sync::BACKSTOP_TIMEOUT,
        sliding_sync::handle(&sync_state, &user_id, req),
    )
    .await;

    match handled {
        Ok(Ok(resp)) => {
            let wire = SyncResponseWire::from(resp.response);
            info!(
                %user_id,
                body = %serde_json::to_string(&wire).unwrap_or_default(),
                "sync response"
            );
            (StatusCode::OK, Json(wire)).into_response()
        }
        Ok(Err(SyncError::UnknownPos)) => {
            error_response(StatusCode::BAD_REQUEST, "M_UNKNOWN_POS", "Unknown position")
        }
        Ok(Err(SyncError::BadRequest(msg))) => {
            error_response(StatusCode::BAD_REQUEST, "M_INVALID_PARAM", msg)
        }
        Ok(Err(SyncError::Storage(e))) => error_response(
            StatusCode::INTERNAL_SERVER_ERROR,
            "M_UNKNOWN",
            &e.to_string(),
        ),
        Ok(Err(SyncError::EventConversion(e))) => error_response(
            StatusCode::INTERNAL_SERVER_ERROR,
            "M_UNKNOWN",
            &e.to_string(),
        ),
        Err(_elapsed) => {
            error!(
                %user_id,
                conn_id,
                pos = pos.as_deref().unwrap_or("<initial>"),
                backstop_secs = sliding_sync::BACKSTOP_TIMEOUT.as_secs(),
                "sliding-sync handler exceeded backstop deadline: the long-poll is \
                 wedged (not an executor stall — other requests are being served). \
                 Dropping the handler to free the conn lock; returning 504 so the \
                 client's sync loop recovers."
            );
            dump_wedged_tasks().await;
            error_response(
                StatusCode::GATEWAY_TIMEOUT,
                "M_UNKNOWN",
                "sync handler backstop deadline exceeded",
            )
        }
    }
}

/// Log a full task dump when the sliding-sync backstop fires, to pin the exact
/// await the wedged handler is parked on.
///
/// Real dumps need `--cfg tokio_unstable` **and** `--features task-dump` (which
/// enables tokio's `taskdump`, pulling in `backtrace`) — off by default so
/// normal builds stay lean. To capture backtraces on the next repro, build the
/// FFI lib with e.g.
/// `RUSTFLAGS="--cfg tokio_unstable" cargo build -p neutrino-ffi --features task-dump`.
/// Backtraces are only usable with frame pointers (`-C force-frame-pointers=yes`).
#[cfg(all(tokio_unstable, feature = "task-dump"))]
async fn dump_wedged_tasks() {
    // `Handle::dump` re-polls every task in a tracing mode and can fail to
    // terminate if a worker is blocked, so the tokio docs recommend pairing it
    // with an explicit timeout.
    match tokio::time::timeout(
        Duration::from_secs(5),
        tokio::runtime::Handle::current().dump(),
    )
    .await
    {
        Ok(dump) => {
            for task in dump.tasks().iter() {
                error!(task_id = %task.id(), trace = %task.trace(), "wedged-sync taskdump");
            }
        }
        Err(_) => error!("wedged-sync taskdump timed out (a runtime worker is blocked)"),
    }
}

/// Fallback when task dumps aren't compiled in — see the `cfg`-enabled variant.
#[cfg(not(all(tokio_unstable, feature = "task-dump")))]
async fn dump_wedged_tasks() {
    error!(
        "task dump unavailable: rebuild with RUSTFLAGS=\"--cfg tokio_unstable\" and \
         --features task-dump to capture task backtraces when the sync backstop fires"
    );
}

/// Build a `msc4186::Request` from the JSON body plus the `pos` and `timeout`
/// query parameters. The body fields (`conn_id`, `txn_id`, `lists`,
/// `room_subscriptions`, `extensions`) come from JSON; the query fields
/// override whatever was in the body.
///
/// Ruma's `#[request]` macro doesn't derive plain `Deserialize` on
/// `msc4186::Request` (it generates an `IncomingRequest` impl meant for
/// reconstructing the full HTTP request shape). The inner field types DO
/// derive `Deserialize`, so we go through a thin wrapper that mirrors only
/// the body-side fields and copy them onto a fresh `msc4186::Request`.
fn build_sync_request(
    query: &HashMap<String, String>,
    body: Value,
) -> Result<msc4186::Request, serde_json::Error> {
    let body_typed: SyncRequestBody =
        if body.is_null() || matches!(&body, Value::Object(m) if m.is_empty()) {
            SyncRequestBody::default()
        } else {
            serde_json::from_value(body)?
        };

    let mut req = msc4186::Request::new();
    req.conn_id = body_typed.conn_id;
    req.txn_id = body_typed.txn_id;
    req.lists = body_typed.lists;
    req.room_subscriptions = body_typed.room_subscriptions;
    req.extensions = body_typed.extensions;

    if let Some(p) = query.get("pos") {
        req.pos = Some(p.clone());
    }
    if let Some(t) = query.get("timeout")
        && let Ok(ms) = t.parse::<u64>()
    {
        req.timeout = Some(Duration::from_millis(ms));
    }
    Ok(req)
}

/// Deserializable mirror of the *body* half of `msc4186::Request`. The query
/// fields (`pos`, `timeout`, `set_presence`) are handled separately.
#[derive(Default, Deserialize)]
struct SyncRequestBody {
    #[serde(default)]
    conn_id: Option<String>,
    #[serde(default)]
    txn_id: Option<String>,
    #[serde(default)]
    lists: BTreeMap<String, msc4186::request::List>,
    #[serde(default)]
    room_subscriptions: BTreeMap<OwnedRoomId, msc4186::request::RoomSubscription>,
    #[serde(default)]
    extensions: msc4186::request::Extensions,
}

/// Serializable mirror of `msc4186::Response`. Same trick — ruma's `#[response]`
/// macro doesn't derive plain `Serialize` on the outer type, but its inner
/// field types do.
#[derive(Serialize)]
struct SyncResponseWire {
    #[serde(skip_serializing_if = "Option::is_none")]
    txn_id: Option<String>,
    pos: String,
    #[serde(skip_serializing_if = "BTreeMap::is_empty")]
    lists: BTreeMap<String, msc4186::response::List>,
    #[serde(skip_serializing_if = "BTreeMap::is_empty")]
    rooms: BTreeMap<OwnedRoomId, msc4186::response::Room>,
    // Ruma's own emptiness check, not a local one: it covers every extension
    // field it knows about, so a newly-populated extension (receipts) can't be
    // silently dropped here by a predicate that predates it.
    #[serde(skip_serializing_if = "msc4186::response::Extensions::is_empty")]
    extensions: msc4186::response::Extensions,
}

impl From<msc4186::Response> for SyncResponseWire {
    fn from(r: msc4186::Response) -> Self {
        Self {
            txn_id: r.txn_id,
            pos: r.pos,
            lists: r.lists,
            rooms: r.rooms,
            extensions: r.extensions,
        }
    }
}

/// Extract the localpart from a login identifier that may be a full MXID
/// (`@bob:server`) or already a bare localpart (`bob`).
#[cfg(feature = "multi-user-shim")]
fn localpart_of(identifier: &str) -> String {
    if let Some(rest) = identifier.strip_prefix('@') {
        rest.split_once(':')
            .map(|(lp, _)| lp)
            .unwrap_or(rest)
            .to_owned()
    } else {
        identifier.to_owned()
    }
}

fn error_response(status: StatusCode, errcode: &str, error: &str) -> axum::response::Response {
    (status, Json(json!({"errcode": errcode, "error": error}))).into_response()
}

/// # `POST /_matrix/client/v3/keys/query`
///
/// E2EE stub: returns the device keys stored by the last upload, if any.
async fn keys_query<S: Store>(state: State<AppState<S>>, body: Json<Value>) -> Json<Value> {
    info!("Received query: {:?}", body.0);

    if let Some(keys) = &lock_app(&state.0).keys {
        info!(
            "Returning stored keys: {}",
            serde_json::to_string(&keys).unwrap_or_default()
        );
        Json(keys.clone())
    } else {
        Json(json!({
            "device_keys": {},
        }))
    }
}

/// # `POST /_matrix/client/v3/keys/upload`
///
/// E2EE stub: stores the first uploaded device keys and reports a fixed
/// one-time key count.
async fn keys_upload<S: Store>(state: State<AppState<S>>, body: Json<Value>) -> Json<Value> {
    info!("Received keys upload: {:?}", body.0);

    let mut app = lock_app(&state.0);
    let body = body.0;

    if app.keys.is_none()
        && let Some(device_keys) = body.pointer("/device_keys")
    {
        let user_id = app.config.user_id();
        app.keys = Some(json!({
            "device_keys": {
                user_id: { "DEVICEID": device_keys.clone() }
            }
        }));
    }

    Json(json!({
      "one_time_key_counts": {
        "signed_curve25519": 100
      }
    }))
}

/// # `POST /_matrix/client/v3/keys/device_signing/upload`
///
/// E2EE stub: merges the uploaded cross-signing keys into the stored keys.
async fn device_signing_upload<S: Store>(
    state: State<AppState<S>>,
    body: Json<Value>,
) -> Json<Value> {
    let mut app = lock_app(&state.0);

    let mut body = body.0;
    if let Some(obj) = body.as_object_mut() {
        obj.remove("auth");
    }

    // Merge the (auth-stripped) cross-signing keys into the stored blob.
    // No-op unless a prior `keys_upload` created `app.keys` as an object and
    // the body is itself an object — a malformed body must not panic the
    // stub handler.
    if let Some(keys) = app.keys.as_mut().and_then(Value::as_object_mut)
        && let Some(body_obj) = body.as_object()
    {
        keys.extend(body_obj.clone());
    }

    Json(json!({}))
}

/// # `POST /_matrix/client/v3/keys/signatures/upload`
///
/// E2EE stub: merges the uploaded signatures into the stored device keys.
async fn signatures_upload<S: Store>(state: State<AppState<S>>, body: Json<Value>) -> Json<Value> {
    info!("Received signatures upload: {:?}", body.0);
    let mut app = lock_app(&state.0);
    let user_id = app.config.user_id();

    // Extract the uploaded signatures map. Absent/malformed path → nothing to
    // merge; return the stub without touching stored keys.
    let sigs = body
        .pointer(&format!("/{0}/DEVICEID/signatures/{0}", user_id))
        .and_then(Value::as_object)
        .cloned();

    if let Some(sigs) = sigs
        && let Some(keys) = &mut app.keys
    {
        info!(
            "Adding signatures to stored keys {:?}",
            serde_json::to_string(keys).unwrap_or_default()
        );
        if let Some(target) = keys
            .pointer_mut(&format!(
                "/device_keys/{0}/DEVICEID/signatures/{0}",
                user_id
            ))
            .and_then(Value::as_object_mut)
        {
            target.extend(sigs);
        }
    }

    Json(json!({}))
}

/// Resolve a user's display name: the local user's from the persistent
/// [`IdentityStore`] (falling back to [`DEFAULT_DISPLAY_NAME`]), a discovered
/// peer's from the [`DiscoveryRegistry`] (matched on the user id's
/// `server_name`). `None` only for an unknown remote user.
async fn resolve_display_name<S: Store>(state: &AppState<S>, user_id: &str) -> Option<String> {
    let (is_self, store, discovery) = {
        let app = lock_app(state);
        (
            user_id == app.config.user_id(),
            app.store.clone(),
            app.discovery.clone(),
        )
    };
    if is_self {
        return Some(local_display_name(&*store).await);
    }
    user_id
        .rsplit_once(':')
        .and_then(|(_, server_name)| discovery.get(server_name))
        .map(|peer| peer.display_name)
}

/// The local user's stored display name, falling back to
/// [`DEFAULT_DISPLAY_NAME`] when never set. This is the server-wide display
/// name both reported for the local user's profile and embedded into the
/// `m.room.member` events the server authors for the local user.
pub(crate) async fn local_display_name(store: &impl IdentityStore) -> String {
    store
        .get_display_name()
        .await
        .ok()
        .flatten()
        .unwrap_or_else(|| DEFAULT_DISPLAY_NAME.to_string())
}

/// Set `content.displayname` on an `m.room.member` content object. The server
/// is authoritative for its local users' profile, so the member events it
/// authors for a local user carry the server-wide display name (a no-op if
/// `content` is not a JSON object).
pub(crate) fn set_member_displayname(content: &mut Value, name: &str) {
    if let Some(obj) = content.as_object_mut() {
        obj.insert("displayname".to_owned(), Value::String(name.to_owned()));
    }
}

/// Remove `join_authorised_via_users_server` from `m.room.member` content. Only
/// a restricted join names an authoriser, and only the join handler judges
/// one; a name copied or supplied into any other member event would need the
/// named server's signature (rule 5.2).
pub(crate) fn strip_join_authoriser(content: &mut Value) {
    if let Some(obj) = content.as_object_mut() {
        obj.remove(neutrino_event::JOIN_AUTHORISER_FIELD);
    }
}

#[derive(serde::Deserialize)]
struct SetDisplayNameRequest {
    #[serde(default)]
    displayname: String,
}

/// # `PUT /_matrix/client/v3/profile/{userId}/displayname`
///
/// Sets the local user's display name
/// (https://spec.matrix.org/v1.18/client-server-api/#put_matrixclientv3profileuseriddisplayname).
/// Persists it in the [`IdentityStore`] (the embedded server is single-user, so
/// the name is server-wide) and re-emits the user's `m.room.member` in every room
/// they are joined to, as the spec asks of servers.
async fn put_display_name<S: Store>(
    state: State<AppState<S>>,
    axum::extract::Path(user_id): axum::extract::Path<String>,
    Json(req): Json<SetDisplayNameRequest>,
) -> axum::response::Response {
    let user: OwnedUserId = match user_id.parse() {
        Ok(u) => u,
        Err(e) => {
            return error_response(StatusCode::BAD_REQUEST, "M_INVALID_PARAM", &e.to_string());
        }
    };
    let store = lock_app(&state.0).store.clone();
    match store.set_display_name(&req.displayname).await {
        Ok(()) => {
            // Signal the BLE transport (if any) to re-advertise the new name.
            if let Some(tx) = &lock_app(&state.0).display_name_tx {
                let _ = tx.send(req.displayname.clone());
            }
            propagate_display_name(&state.0, &user, &req.displayname).await;
            Json(json!({})).into_response()
        }
        Err(e) => error_response(
            StatusCode::INTERNAL_SERVER_ERROR,
            "M_UNKNOWN",
            &e.to_string(),
        ),
    }
}

/// Carry a changed display name into every room `user` is joined to: the
/// current member event, `displayname` swapped, sent through the room actor
/// as a fresh join. Per-room failures are logged, not surfaced — the name is
/// already stored, and a room that cannot take the event now picks the name
/// up on the user's next membership event, as before.
async fn propagate_display_name<S: Store>(state: &AppState<S>, user: &OwnedUserId, name: &str) {
    let (store, registry) = {
        let app = lock_app(state);
        (app.store.clone(), app.room_registry.clone())
    };
    let rooms = match store.joined_rooms(user).await {
        Ok(rooms) => rooms,
        Err(e) => {
            warn!(%user, error = %e, "display name: could not list joined rooms");
            return;
        }
    };
    for room_id in rooms {
        let current = store
            .current_state_event(&room_id, "m.room.member", user.as_str())
            .await;
        let mut content = match current {
            Ok(Some(ev)) => serde_json::from_str(ev.content.get()).unwrap_or(json!({})),
            Ok(None) => continue,
            Err(e) => {
                warn!(%room_id, %user, error = %e, "display name: could not read member event");
                continue;
            }
        };
        set_member_displayname(&mut content, name);
        strip_join_authoriser(&mut content);
        if let Err(e) = registry
            .send_event(
                &room_id,
                user.clone(),
                "m.room.member".to_owned(),
                Some(user.to_string()),
                content,
            )
            .await
        {
            warn!(%room_id, %user, error = %e, "display name: could not re-emit member event");
        }
    }
}

/// Default result cap when the client omits `limit`
/// (https://spec.matrix.org/v1.18/client-server-api/#post_matrixclientv3user_directorysearch).
fn default_search_limit() -> usize {
    10
}

#[derive(serde::Deserialize)]
struct SearchRequest {
    search_term: String,
    #[serde(default = "default_search_limit")]
    limit: usize,
}

/// # `POST /_matrix/client/v3/user_directory/search`
///
/// Searches for users.
///
/// The embedded server has no Matrix-level user directory: it answers from the
/// out-of-band [`DiscoveryRegistry`] (peers seen over the BLE mesh). Each peer's
/// user id is rebuilt as `@{localpart}:{server_name}` from its stored fields; a
/// peer whose advertised data doesn't form a syntactically valid id is skipped
/// rather than failing the whole search.
async fn user_directory_search<S: Store>(
    state: State<AppState<S>>,
    Json(req): Json<SearchRequest>,
) -> Json<Value> {
    let mut matches = state.discovery().search(&req.search_term);
    // The spec caps the list at `limit` and flags whether that truncated it.
    let limited = matches.len() > req.limit;
    matches.truncate(req.limit);
    let results: Vec<Value> = matches
        .into_iter()
        .filter_map(|(server_name, peer)| {
            let user_id: OwnedUserId = format!("@{}:{}", peer.localpart, server_name)
                .parse()
                .ok()?;
            Some(json!({ "user_id": user_id, "display_name": peer.display_name }))
        })
        .collect();
    Json(json!({ "results": results, "limited": limited }))
}

/// # `GET /_matrix/client/v3/user/{userId}/account_data/{type}`
///
/// Stub: global account data is not stored, so this is always 404.
async fn get_account_data(
    axum::extract::Path((_user_id, _account_data_type)): axum::extract::Path<(String, String)>,
) -> (StatusCode, Json<Value>) {
    (
        StatusCode::NOT_FOUND,
        Json(json!({
             "errcode": "M_NOT_FOUND",
              "error": "No current backup version"
        })),
    )
}

/// # `GET /_matrix/client/v3/profile/{userId}`
///
/// Gets a user's profile. An unknown remote user yields an empty profile
/// (`{}`) — the spec permits an absent `displayname`, and there is no profile
/// store to 404 a never-seen peer against.
async fn profile<S: Store>(
    state: State<AppState<S>>,
    axum::extract::Path(user_id): axum::extract::Path<String>,
) -> Json<Value> {
    let mut profile = serde_json::Map::new();
    if let Some(dn) = resolve_display_name(&state.0, &user_id).await {
        profile.insert("displayname".to_owned(), Value::String(dn));
    }
    let host_profiles = lock_app(&state.0).sync_state.host_profiles.subscribe();
    if let Ok(user) = user_id.parse::<OwnedUserId>() {
        for (field, values) in host_profiles.borrow().iter() {
            if let Some(value) = values.get(&user) {
                profile.insert(field.as_str().to_owned(), value.clone());
            }
        }
    }
    Json(Value::Object(profile))
}

/// # `GET /_matrix/client/v3/profile/{userId}/displayname`
///
/// Gets a user's display name: the keyed variant of [`profile`], returning
/// only the `displayname` field.
async fn get_display_name<S: Store>(
    state: State<AppState<S>>,
    axum::extract::Path(user_id): axum::extract::Path<String>,
) -> Json<Value> {
    match resolve_display_name(&state.0, &user_id).await {
        Some(dn) => Json(json!({ "displayname": dn })),
        None => Json(json!({})),
    }
}

/// # `PUT /_matrix/client/v3/profile/{userId}/avatar_url`
///
/// Stub: accepts and discards the avatar, since there is no media repository
/// to serve it from
/// (https://spec.matrix.org/v1.18/client-server-api/#put_matrixclientv3profileuseridavatar_url).
async fn put_avatar_url() -> Json<Value> {
    Json(json!({}))
}

/// # `GET /_matrix/client/v3/room_keys/version`
///
/// Key backup stub: there is never a backup, so this is always 404.
async fn get_room_keys() -> (StatusCode, Json<Value>) {
    (
        StatusCode::NOT_FOUND,
        Json(json!({
             "errcode": "M_NOT_FOUND",
              "error": "No current backup version"
        })),
    )
}

async fn create_room<S: Store>(
    State(state): State<AppState<S>>,
    AuthUser(sender): AuthUser,
    Json(body): Json<Value>,
) -> axum::response::Response {
    // The request shouldn't be cancelled by the client, as it is non-atomic
    // We still want to return errors that happen in the process, though.
    match tokio::spawn(async move { run_create_room(&state, sender, &body).await }).await {
        Ok(resp) => resp,
        Err(e) => error_response(
            StatusCode::INTERNAL_SERVER_ERROR,
            "M_UNKNOWN",
            &format!("createRoom task failed: {e}"),
        ),
    }
}

/// How many create events createRoom builds before giving up on finding an
/// unused room id.
const CREATE_ROOM_ATTEMPTS: u32 = 5;

/// The range, in milliseconds, of the random delay before createRoom rebuilds
/// a create event whose room id is taken.
const CREATE_ROOM_RETRY_DELAY_MS: std::ops::RangeInclusive<u64> = 1..=10;

/// The createRoom logic proper, run detached from the request by [`create_room`].
async fn run_create_room<S: Store>(
    state: &AppState<S>,
    sender: OwnedUserId,
    body: &Value,
) -> axum::response::Response {
    let (store, own_server, policy) = {
        let app = lock_app(state);
        (
            app.store.clone(),
            app.config.server_name.clone(),
            app.policy.clone(),
        )
    };

    // Build the spec-mandated initial-state batch (create → join →
    // power_levels → join_rules → history_visibility, plus name/topic when
    // requested). Each event is built on the running heads, server-side
    // `auth_events` selected, and verified through `RoomCore::apply_pdu` before
    // it's persisted — see `build_initial_events`. Only *local* invitees are
    // baked into the batch; remote invitees are federated separately below.
    let display_name = local_display_name(&*store).await;
    let mut attempt = 1;
    let room_id = loop {
        let (create, initial) =
            match build_initial_events(&sender, body, &own_server, &display_name, &policy) {
                Ok(batch) => batch,
                Err(e) => {
                    let (status, errcode) = e.status();
                    return error_response(status, errcode, &e.to_string());
                }
            };

        // The store requires `create_room` to register the room before any
        // `persist_event` calls succeed. The create event lands via the trait's
        // dedicated path; the rest of the batch comes through alongside as
        // `initial_events` so the whole thing is one transaction. The chain is
        // linear, so `create_room`'s `last()` forward-extremity seeding is correct.
        match store.create_room(&create, &initial).await {
            Ok(()) => break create.room_id,
            // A room id is the hash of its create event, so an identical
            // request within the same millisecond names an existing room. A
            // rebuild after a random delay stamps a different timestamp, and
            // the randomness spreads out concurrent requests that collided.
            Err(_)
                if attempt < CREATE_ROOM_ATTEMPTS
                    && matches!(store.room_exists(&create.room_id).await, Ok(true)) =>
            {
                attempt += 1;
                tokio::time::sleep(Duration::from_millis(rand::random_range(
                    CREATE_ROOM_RETRY_DELAY_MS,
                )))
                .await;
            }
            Err(e) => {
                return error_response(
                    StatusCode::INTERNAL_SERVER_ERROR,
                    "M_UNKNOWN",
                    &e.to_string(),
                );
            }
        }
    };

    // Federate each *remote* invitee via the dedicated `/invite` handshake — a
    // remote user's server isn't in the room yet, so it's not in the joined-set
    // that transaction fan-out reaches; only `federated_invite` (PUT
    // /federation/v2/invite) can deliver the invite. Local invitees already rode
    // the initial batch. Best-effort: the room is persisted, so a failed invite
    // is logged and left for the client to retry rather than unwinding the room.
    for target in invite_targets(&sender, body) {
        if target.server_name().as_str() == own_server {
            continue;
        }
        let resp = crate::federation::invite::federated_invite(
            state,
            sender.clone(),
            &room_id,
            &target,
            None,
        )
        .await;
        if !resp.status().is_success() {
            warn!(%room_id, invitee = %target, status = %resp.status(), "createRoom: failed to federate invite to remote invitee");
        }
    }

    (StatusCode::OK, Json(json!({"room_id": room_id}))).into_response()
}

/// The validated `invite` targets from a createRoom body, minus the creator and
/// malformed entries (best-effort — a bad entry is skipped, not a room-creation
/// failure). Shared by [`build_initial_events`] (bakes *local* invitees into the
/// initial batch) and [`create_room`] (federates *remote* invitees as a
/// follow-up), so the two split the same list on the same rules.
fn invite_targets(sender: &OwnedUserId, body: &Value) -> Vec<OwnedUserId> {
    let Some(invitees) = body.pointer("/invite").and_then(Value::as_array) else {
        return Vec::new();
    };
    invitees
        .iter()
        .filter_map(Value::as_str)
        .filter(|t| *t != sender.as_str())
        .filter_map(|t| OwnedUserId::try_from(t).ok())
        .collect()
}

/// Error building the createRoom initial-state batch.
#[derive(Debug, thiserror::Error)]
enum CreateRoomError {
    #[error("building initial event: {0}")]
    Build(#[from] FormatError),
    #[error("initial event rejected by auth rules: {0}")]
    Apply(#[from] CoreError),
    /// `apply_pdu` produced no `Persist` effect. createRoom events are
    /// server-authored on valid heads, so they neither reject nor no-op —
    /// unreachable in practice, surfaced rather than panicked on.
    #[error("initial event produced no persist effect")]
    NotApplied,
    #[error("malformed initial_state: {0}")]
    InitialState(#[from] serde_json::Error),
    #[error("power_level_content_override is not an object")]
    PowerLevelOverride,
    /// An event built from client-supplied `initial_state` content failed
    /// validation.
    #[error("invalid initial_state event: {0}")]
    InvalidContent(FormatError),
    /// Client-supplied `initial_state` content could not be applied.
    #[error("invalid initial_state: {0}")]
    InvalidState(CoreError),
    /// The auth rules rejected an initial event; only client-supplied
    /// `initial_state` content can cause this.
    #[error("auth rules rejected the initial {0} event")]
    Rejected(String),
}

impl CreateRoomError {
    /// Attributes a failure to build or apply an event from client-supplied
    /// content to the client.
    fn client_supplied(self) -> Self {
        match self {
            Self::Build(e) => Self::InvalidContent(e),
            Self::Apply(e) => Self::InvalidState(e),
            other => other,
        }
    }

    fn status(&self) -> (StatusCode, &'static str) {
        match self {
            Self::InitialState(_) | Self::PowerLevelOverride | Self::InvalidContent(_) => {
                (StatusCode::BAD_REQUEST, "M_BAD_JSON")
            }
            Self::InvalidState(_) | Self::Rejected(_) => {
                (StatusCode::BAD_REQUEST, "M_INVALID_ROOM_STATE")
            }
            Self::Build(_) | Self::Apply(_) | Self::NotApplied => {
                (StatusCode::INTERNAL_SERVER_ERROR, "M_UNKNOWN")
            }
        }
    }
}

/// The state event types a createRoom `initial_state` entry may set: those
/// neutrino implements. Entries of any other type are ignored.
const INITIAL_STATE_TYPES: [StateEventType; 5] = [
    StateEventType::RoomPowerLevels,
    StateEventType::RoomJoinRules,
    StateEventType::RoomHistoryVisibility,
    StateEventType::RoomName,
    StateEventType::RoomTopic,
];

/// The content of each honoured `initial_state` entry of a createRoom body, by
/// event type. A later entry of a type replaces an earlier one. Every type in
/// [`INITIAL_STATE_TYPES`] has an empty state key, which validating the entry
/// enforces.
struct InitialState(HashMap<StateEventType, Value>);

impl InitialState {
    fn from_body(body: &Value) -> Result<Self, CreateRoomError> {
        let entries: Vec<Raw<AnyInitialStateEvent>> = match body.get("initial_state") {
            Some(entries) => serde_json::from_value(entries.clone())?,
            None => Vec::new(),
        };
        let mut contents = HashMap::new();
        for entry in entries {
            let Some(event_type) = entry.get_field::<StateEventType>("type")? else {
                continue;
            };
            if !INITIAL_STATE_TYPES.contains(&event_type) {
                continue;
            }
            // Validates the content and state key against the type.
            entry.deserialize()?;
            let content = entry
                .get_field::<Value>("content")?
                .unwrap_or_else(|| json!({}));
            contents.insert(event_type, content);
        }
        Ok(Self(contents))
    }

    fn take(&mut self, event_type: &StateEventType) -> Option<Value> {
        self.0.remove(event_type)
    }

    fn or_insert(&mut self, event_type: StateEventType, content: Value) {
        self.0.entry(event_type).or_insert(content);
    }
}

/// Pull the persisted (`auth_events`-stamped) event out of `apply_pdu`'s
/// effects. createRoom always accepts its own server-authored events, so the
/// `Persist` is always present; its absence is an internal bug.
fn persisted_event(effects: Vec<Effect>) -> Result<Arc<Event>, CreateRoomError> {
    effects
        .into_iter()
        .find_map(|e| match e {
            Effect::Persist { event } => Some(event),
            Effect::UpdateCurrentState(_) => None,
        })
        .ok_or(CreateRoomError::NotApplied)
}

/// Build the spec-mandated initial-state sequence for a new room, returning
/// the create event and the ordered tail (join → power_levels → join_rules →
/// history_visibility, then optional name/topic). Drives a transient
/// `RoomCore` + in-memory provider so every event is built on the real heads,
/// carries server-computed `auth_events`, and is auth-checked via `apply`
/// before it's persisted. The chain is linear (each event sits on the single
/// current head), so the last event is the sole head of both DAGs.
///
/// An `initial_state` entry of a type in [`INITIAL_STATE_TYPES`] replaces the
/// default event of that type; the `name` and `topic` keys in turn replace
/// `initial_state`. By default `join_rules` is taken from the request's
/// `preset` (or `visibility` when no preset is given — see [`join_rule_for`])
/// and `history_visibility` is `shared`, which every standard preset agrees
/// on. `power_level_content_override` applies only when `initial_state` sets
/// no power levels (see [`overridden_power_levels`]). Aliases and guest access
/// are not honoured.
fn build_initial_events(
    sender: &OwnedUserId,
    body: &Value,
    own_server: &str,
    display_name: &str,
    policy: &neutrino_event::EventPolicy,
) -> Result<(Event, Vec<Event>), CreateRoomError> {
    // The version this room is created under — the medium's if it declared one,
    // else the base. It is stamped into `content.room_version` (which is how
    // every peer learns it) and names every event below.
    let version = policy.versions.default_for_new_rooms().clone();

    // create is special: no parents, room_id derived from its own event_id.
    let create = EventBuilder::new(sender.clone(), "m.room.create".to_owned(), version.clone())
        .state_key(String::new())
        .content(create_content(sender, body, &version))
        .signer(policy.signer().cloned())
        .build()?;

    let mut initial_state = InitialState::from_body(body)?;
    if let Some(content) = overridden_power_levels(body)? {
        initial_state.or_insert(StateEventType::RoomPowerLevels, content);
    }

    let mut room = RoomCore::new(create.room_id.clone(), version);
    let mut provider = InMemoryStateProvider::new();
    room.apply_pdu(create.clone(), &provider)?;
    provider.insert(Arc::new(create.clone()));

    let mut initial: Vec<Event> = Vec::new();
    let mut add =
        |event_type: &str, state_key: &str, content: Value| -> Result<(), CreateRoomError> {
            let ev = room.build_local_event(
                sender.clone(),
                event_type.to_owned(),
                Some(state_key.to_owned()),
                content,
                policy.signer(),
            )?;
            // apply_pdu is the sole authority for `auth_events`, stamping them
            // onto the event it hands back via `Persist` — persist *that*, not
            // the pre-apply build output (which has empty auth_events).
            let stored = persisted_event(room.apply_pdu(ev, &provider)?)?;
            if stored.rejected {
                return Err(CreateRoomError::Rejected(event_type.to_owned()));
            }
            provider.insert(stored.clone());
            initial.push((*stored).clone());
            Ok(())
        };

    let mut join_content = json!({ "membership": "join" });
    set_member_displayname(&mut join_content, display_name);
    add("m.room.member", sender.as_str(), join_content)?;
    for (event_type, default) in [
        (StateEventType::RoomPowerLevels, default_power_levels()),
        (
            StateEventType::RoomJoinRules,
            json!({ "join_rule": join_rule_for(body) }),
        ),
        (
            StateEventType::RoomHistoryVisibility,
            json!({ "history_visibility": "shared" }),
        ),
    ] {
        match initial_state.take(&event_type) {
            Some(content) => add(&event_type.to_string(), "", content)
                .map_err(CreateRoomError::client_supplied)?,
            None => add(&event_type.to_string(), "", default)?,
        }
    }
    for (event_type, key) in [
        (StateEventType::RoomName, "name"),
        (StateEventType::RoomTopic, "topic"),
    ] {
        let from_key = body
            .get(key)
            .and_then(Value::as_str)
            .map(|v| json!({ key: v }));
        match (from_key, initial_state.take(&event_type)) {
            (Some(content), _) => add(&event_type.to_string(), "", content)?,
            (None, Some(content)) => add(&event_type.to_string(), "", content)
                .map_err(CreateRoomError::client_supplied)?,
            (None, None) => {}
        }
    }

    // Honour the request's `invite` list, but only for *local* invitees: emit one
    // invite member event per local target, authored by the creator — who is
    // joined with implicit MAX power, so rule 5.4 accepts it. Remote invitees
    // cannot ride the initial batch (their server isn't in the room yet, so
    // nothing federates the event to them); `create_room` delivers those via the
    // dedicated `/invite` handshake instead. `is_direct` is propagated onto the
    // invite content when the request sets it.
    let is_direct = body.pointer("/is_direct").and_then(Value::as_bool) == Some(true);
    for target in invite_targets(sender, body) {
        if target.server_name().as_str() != own_server {
            continue;
        }
        let mut content = json!({ "membership": "invite" });
        if is_direct {
            content["is_direct"] = json!(true);
        }
        // Local invitees only reach this branch (remote ones are skipped
        // above), so their displayname is our server-wide name.
        set_member_displayname(&mut content, display_name);
        add("m.room.member", target.as_str(), content)?;
    }

    Ok((create, initial))
}

/// The `m.room.create` content for a new room: `room_version`, plus — under
/// the `trusted_private_chat` preset — every `invite` target as an
/// `additional_creators` entry (MSC4289). That is how the preset's "invitees
/// share the creator's power" is expressed in a v12-family room, and it is
/// what Synapse does: creators hold implicit infinite power, which a numeric
/// `users` entry cannot express, and a `users` entry would break the moment an
/// invitee replaces the power-levels event without re-listing themselves.
///
/// The preset's creators are *unioned* with any the client named in
/// `creation_content.additional_creators`, never substituted for them. The
/// creator is never listed (`invite_targets` drops them) and the list is
/// sorted + deduplicated, since rule 1.4 only demands valid user ids.
/// Malformed entries are dropped, matching `invite_targets`. Of the other
/// `creation_content` keys, only a string `type` (the room type) is read.
fn create_content(sender: &OwnedUserId, body: &Value, version: &RoomVersion) -> Value {
    let mut content = json!({ "room_version": version.id });
    if let Some(room_type) = body
        .pointer("/creation_content/type")
        .and_then(Value::as_str)
    {
        content["type"] = json!(room_type);
    }
    let mut creators: Vec<String> = body
        .pointer("/creation_content/additional_creators")
        .and_then(Value::as_array)
        .map(|entries| {
            entries
                .iter()
                .filter_map(Value::as_str)
                .filter_map(|s| s.parse::<OwnedUserId>().ok())
                .filter(|u| u != sender)
                .map(|u| u.to_string())
                .collect()
        })
        .unwrap_or_default();
    if body.pointer("/preset").and_then(Value::as_str) == Some("trusted_private_chat") {
        creators.extend(
            invite_targets(sender, body)
                .into_iter()
                .map(|u| u.to_string()),
        );
    }
    creators.sort();
    creators.dedup();
    if !creators.is_empty() {
        content["additional_creators"] = json!(creators);
    }
    content
}

/// Spec-default `m.room.power_levels` content for a new room. Room v12 makes
/// the creator(s) implicitly all-powerful (and rule 10.4 forbids naming a
/// creator in `users`), so `users` is left empty rather than pinning anyone at
/// a numeric level — `trusted_private_chat` invitees included, who are
/// creators via [`create_content`].
fn default_power_levels() -> Value {
    json!({
        "ban": 50,
        "events": {
            "m.room.name": 50,
            "m.room.power_levels": 100,
            "m.room.history_visibility": 100,
            "m.room.canonical_alias": 50,
            "m.room.tombstone": 100,
            "m.room.server_acl": 100,
        },
        "events_default": 0,
        "invite": 0,
        "kick": 50,
        "redact": 50,
        "state_default": 50,
        "users": {},
        "users_default": 0,
        "notifications": { "room": 50 },
    })
}

/// [`default_power_levels`] with each top-level key of the request's
/// `power_level_content_override` replacing its own, or `None` when the
/// request has no override.
fn overridden_power_levels(body: &Value) -> Result<Option<Value>, CreateRoomError> {
    let Some(overrides) = body.get("power_level_content_override") else {
        return Ok(None);
    };
    let Value::Object(overrides) = overrides else {
        return Err(CreateRoomError::PowerLevelOverride);
    };
    let mut content = default_power_levels();
    for (key, value) in overrides {
        content[key] = value.clone();
    }
    Ok(Some(content))
}

/// Resolve the `join_rule` for a new room from the createRoom request, per
/// <https://spec.matrix.org/v1.18/client-server-api/#post_matrixclientv3createroom>.
/// An explicit `preset` wins; otherwise it's derived from `visibility`
/// (`public` ⇒ `public_chat`, else `private_chat`). Only `public_chat` opens
/// the room (`public`); `private_chat` / `trusted_private_chat` (and any
/// unrecognised preset) stay invite-only. `trusted_private_chat`'s invitee
/// power bump lives in [`create_content`] (`additional_creators`).
fn join_rule_for(body: &Value) -> &'static str {
    let is_public = match body.pointer("/preset").and_then(Value::as_str) {
        Some(preset) => preset == "public_chat",
        None => body.pointer("/visibility").and_then(Value::as_str) == Some("public"),
    };
    if is_public { "public" } else { "invite" }
}

/// # `GET /_matrix/client/v3/rooms/{roomId}/members`
///
/// Lists the `m.room.member` events of a room.
async fn members<S: Store>(
    state: State<AppState<S>>,
    axum::extract::Path(room_id): axum::extract::Path<String>,
) -> axum::response::Response {
    let store = lock_app(&state.0).store.clone();
    let rid = match ruma::OwnedRoomId::try_from(room_id.as_str()) {
        Ok(r) => r,
        Err(e) => {
            return error_response(StatusCode::BAD_REQUEST, "M_INVALID_PARAM", &e.to_string());
        }
    };
    let map = match store
        .current_state_events_of_type(&rid, "m.room.member")
        .await
    {
        Ok(m) => m,
        Err(e) => {
            return error_response(
                StatusCode::INTERNAL_SERVER_ERROR,
                "M_UNKNOWN",
                &e.to_string(),
            );
        }
    };
    // Per spec (https://spec.matrix.org/v1.18/client-server-api/#get_matrixclientv3roomsroomidmembers)
    // the default response includes members of every membership; filtering
    // is opt-in via `membership` / `not_membership` query params (which we
    // don't honour — member filtering is out of scope).
    let chunk: Vec<Value> = map
        .into_values()
        .filter_map(|ev| serde_json::from_str::<Value>(ev.raw.get()).ok())
        .collect();
    (StatusCode::OK, Json(json!({"chunk": chunk}))).into_response()
}

/// # `PUT /_matrix/client/v3/rooms/{roomId}/send/{eventType}/{txnId}`
///
/// Sends a message (non-state) event to a room.
async fn put_event<S: Store>(
    state: State<AppState<S>>,
    AuthUser(sender): AuthUser,
    axum::extract::Path((room_id, event_type, txn_id)): axum::extract::Path<(
        String,
        String,
        String,
    )>,
    body: Json<Value>,
) -> axum::response::Response {
    send_via_actor(
        &state.0,
        sender,
        room_id,
        event_type,
        None,
        body.0,
        Some(txn_id),
    )
    .await
}

/// # `PUT /_matrix/client/v3/rooms/{roomId}/state/{eventType}/{stateKey}`
///
/// Sends a state event to a room.
async fn put_state<S: Store>(
    state: State<AppState<S>>,
    AuthUser(sender): AuthUser,
    axum::extract::Path((room_id, event_type, state_key)): axum::extract::Path<(
        String,
        String,
        String,
    )>,
    body: Json<Value>,
) -> axum::response::Response {
    send_via_actor(
        &state.0,
        sender,
        room_id,
        event_type,
        Some(state_key),
        body.0,
        None,
    )
    .await
}

/// # `PUT /_matrix/client/v3/rooms/{roomId}/state/{eventType}`
///
/// Sends a state event with the empty state key (the common case for
/// `m.room.name`, `m.room.topic`, …). Also serves the trailing-slash form.
async fn put_state_empty_key<S: Store>(
    state: State<AppState<S>>,
    AuthUser(sender): AuthUser,
    axum::extract::Path((room_id, event_type)): axum::extract::Path<(String, String)>,
    body: Json<Value>,
) -> axum::response::Response {
    send_via_actor(
        &state.0,
        sender,
        room_id,
        event_type,
        Some(String::new()),
        body.0,
        None,
    )
    .await
}

/// # `GET /_matrix/client/v3/rooms/{roomId}/state`
///
/// Gets every current state event, as a bare array of full (enriched) events.
/// No auth/visibility gating (embedded trusted surface; matches `members`).
async fn get_state_all<S: Store>(
    state: State<AppState<S>>,
    axum::extract::Path(room_id): axum::extract::Path<String>,
) -> axum::response::Response {
    let store = lock_app(&state.0).store.clone();
    let rid = match OwnedRoomId::try_from(room_id.as_str()) {
        Ok(r) => r,
        Err(e) => {
            return error_response(StatusCode::BAD_REQUEST, "M_INVALID_PARAM", &e.to_string());
        }
    };
    let map = match store.current_room_state(&rid).await {
        Ok(m) => m,
        Err(e) => {
            return error_response(
                StatusCode::INTERNAL_SERVER_ERROR,
                "M_UNKNOWN",
                &e.to_string(),
            );
        }
    };
    let events: Vec<Raw<AnyTimelineEvent>> =
        map.values().map(Raw::<AnyTimelineEvent>::from).collect();
    (StatusCode::OK, Json(events)).into_response()
}

/// # `GET /_matrix/client/v3/rooms/{roomId}/state/{eventType}/{stateKey}`
///
/// Gets the current state event. The default response is the event `content`;
/// `?format=event` returns the full enriched event. Reads room state only, so an
/// out-of-band membership (e.g. an invite to a room this server is not in) is
/// not reflected, unlike `/sync`.
async fn get_state_event<S: Store>(
    state: State<AppState<S>>,
    axum::extract::Path((room_id, event_type, state_key)): axum::extract::Path<(
        String,
        String,
        String,
    )>,
    query: Query<HashMap<String, String>>,
) -> axum::response::Response {
    state_event_response(&state.0, &room_id, &event_type, &state_key, &query.0).await
}

/// # `GET /_matrix/client/v3/rooms/{roomId}/state/{eventType}`
///
/// As [`get_state_event`] with the empty state key. Also serves the
/// trailing-slash form.
async fn get_state_event_empty_key<S: Store>(
    state: State<AppState<S>>,
    axum::extract::Path((room_id, event_type)): axum::extract::Path<(String, String)>,
    query: Query<HashMap<String, String>>,
) -> axum::response::Response {
    state_event_response(&state.0, &room_id, &event_type, "", &query.0).await
}

async fn state_event_response<S: Store>(
    state: &AppState<S>,
    room_id: &str,
    event_type: &str,
    state_key: &str,
    query: &HashMap<String, String>,
) -> axum::response::Response {
    let store = lock_app(state).store.clone();
    let rid = match OwnedRoomId::try_from(room_id) {
        Ok(r) => r,
        Err(e) => {
            return error_response(StatusCode::BAD_REQUEST, "M_INVALID_PARAM", &e.to_string());
        }
    };
    // `format` is the spec enum {content, event}; reject anything else with 400
    // (Synapse parses it with `allowed_values=["content","event"]`) rather than
    // silently treating an unknown value as the default.
    let format = query.get("format").map(String::as_str).unwrap_or("content");
    if format != "content" && format != "event" {
        return error_response(
            StatusCode::BAD_REQUEST,
            "M_INVALID_PARAM",
            &format!("Unknown format: {format}"),
        );
    }
    let event = match store.current_state_event(&rid, event_type, state_key).await {
        Ok(Some(e)) => e,
        Ok(None) => {
            return error_response(StatusCode::NOT_FOUND, "M_NOT_FOUND", "Event not found.");
        }
        Err(e) => {
            return error_response(
                StatusCode::INTERNAL_SERVER_ERROR,
                "M_UNKNOWN",
                &e.to_string(),
            );
        }
    };
    if format == "event" {
        (StatusCode::OK, Json(Raw::<AnyTimelineEvent>::from(&event))).into_response()
    } else {
        match serde_json::from_str::<Value>(event.content.get()) {
            Ok(content) => (StatusCode::OK, Json(content)).into_response(),
            Err(e) => error_response(
                StatusCode::INTERNAL_SERVER_ERROR,
                "M_UNKNOWN",
                &e.to_string(),
            ),
        }
    }
}

/// Shared body for the CSAPI write endpoints: build + apply + persist the
/// event through the room's actor (DAG-linked, auth-checked, state-resolved)
/// and return `{ event_id }`. `state_key = None` for a message event,
/// `Some(_)` for a state event.
async fn send_via_actor<S: Store>(
    state: &AppState<S>,
    sender: OwnedUserId,
    room_id: String,
    event_type: String,
    state_key: Option<String>,
    mut content: Value,
    transaction_id: Option<String>,
) -> axum::response::Response {
    let registry = lock_app(state).room_registry.clone();
    if event_type == "m.room.member" {
        strip_join_authoriser(&mut content);
    }
    let parsed_room_id: OwnedRoomId = match room_id.parse() {
        Ok(r) => r,
        Err(e) => {
            return error_response(StatusCode::BAD_REQUEST, "M_INVALID_PARAM", &e.to_string());
        }
    };

    match registry
        .send(
            &parsed_room_id,
            sender,
            event_type,
            state_key,
            content,
            transaction_id,
        )
        .await
    {
        Ok(event) => (StatusCode::OK, Json(json!({ "event_id": event.event_id }))).into_response(),
        Err(e) => room_actor_response(e),
    }
}

/// Map a [`RoomActorError`] to a CSAPI error response.
fn room_actor_response(e: RoomActorError) -> axum::response::Response {
    let (status, code) = match &e {
        RoomActorError::UnknownRoom => (StatusCode::NOT_FOUND, "M_NOT_FOUND"),
        RoomActorError::Build(_) => (StatusCode::BAD_REQUEST, "M_BAD_JSON"),
        RoomActorError::Apply(_) | RoomActorError::Rejected => {
            (StatusCode::FORBIDDEN, "M_FORBIDDEN")
        }
        RoomActorError::Storage(_)
        | RoomActorError::NotApplied
        | RoomActorError::ActorGone
        // A room on our own disk whose version this build cannot speak: a
        // server-side condition, not something the client got wrong.
        | RoomActorError::UnsupportedRoomVersion(_) => {
            (StatusCode::INTERNAL_SERVER_ERROR, "M_UNKNOWN")
        }
    };
    error_response(status, code, &e.to_string())
}

/// # `POST /_matrix/client/v3/pushers/set`
///
/// Push stub: accepts and ignores the pusher.
async fn pushers_set() -> (StatusCode, Json<Value>) {
    (StatusCode::OK, Json(json!({})))
}

#[derive(Serialize)]
struct RoomVisibilityResponse {
    visibility: ruma::api::client::room::Visibility,
}

/// # `GET /_matrix/client/v3/directory/list/room/{roomId}`
///
/// Room directory stub: no room is ever published.
async fn get_room_visibility() -> Json<RoomVisibilityResponse> {
    Json(RoomVisibilityResponse {
        visibility: ruma::api::client::room::Visibility::Private,
    })
}

/// # `PUT /_matrix/client/v3/directory/list/room/{roomId}`
///
/// Room directory stub: accepts and ignores the visibility.
async fn put_room_visibility() -> Json<Value> {
    Json(json!({}))
}

/// # `GET /_matrix/client/v3/capabilities`
///
/// Lists the server's capabilities.
async fn get_capabilities() -> Json<Value> {
    // TODO: advertises "12", not the version createRoom stamps
    // (`RoomVersions::default_for_new_rooms`, e.g. `org.matrix.msc4242.12`).
    Json(json!({
        "capabilities": {
            "m.room_versions": {
                "default": "12",
                "available": { "12": "stable" }
            }
        }
    }))
}

async fn default_fallback() -> (StatusCode, &'static str) {
    // The 404 status on the response is sufficient; no log line needed.
    (
        StatusCode::NOT_FOUND,
        "The requested resource was not found.",
    )
}

/// Test scaffolding shared across modules.
#[cfg(test)]
pub(crate) mod test_support {
    use std::sync::Arc;

    use axum::Router;
    use neutrino_store_sqlite::SqliteStore;
    use ruma::OwnedServerName;
    use tempfile::TempDir;

    /// A store over a throwaway directory; hold the `TempDir` as long as the store.
    pub(crate) async fn fresh_store() -> (Arc<SqliteStore>, TempDir) {
        let tmp = TempDir::new().expect("create tempdir");
        let store = SqliteStore::open_in_dir(tmp.path())
            .await
            .expect("open store");
        (Arc::new(store), tmp)
    }

    /// Bind an axum stub on an ephemeral localhost port and return its
    /// `ServerName` (`127.0.0.1:{port}`) — exactly what the outbound resolver
    /// turns into `http://…`. The listener is bound before the task spawns, so
    /// the OS accept queue absorbs an immediate client connect (no readiness
    /// race).
    pub(crate) async fn spawn_stub(app: Router) -> OwnedServerName {
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let port = listener.local_addr().unwrap().port();
        tokio::spawn(async move {
            axum::serve(listener, app).await.unwrap();
        });
        format!("127.0.0.1:{port}").parse().unwrap()
    }

    /// A `ServerName` for a port nothing listens on: bind to grab a free port,
    /// then drop the listener so every connect attempt is refused.
    pub(crate) async fn dead_peer() -> OwnedServerName {
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let port = listener.local_addr().unwrap().port();
        drop(listener);
        format!("127.0.0.1:{port}").parse().unwrap()
    }
}

#[cfg(test)]
mod tests {
    use super::{
        AppState, Command, Config, ControlFlow, DiscoveryRegistry, Event, EventPolicy, OwnedUserId,
        StatusCode, TcpListener, Value, build_initial_events, build_router, create_content,
        dispatch, handle, invite_targets, join_rule_for, mpsc,
    };
    use neutrino_store_sqlite::SqliteStore;
    use serde_json::json;
    use std::sync::Arc;
    use std::time::Duration;
    use tempfile::TempDir;

    /// The wire mirror must keep an extensions object that carries *only*
    /// receipts. An emptiness predicate that knows only to-device and e2ee
    /// drops the whole object for a receipts-only response, silently
    /// discarding the synthesised receipt at the JSON edge.
    #[test]
    fn wire_keeps_a_receipts_only_extensions_object() {
        use ruma::api::client::sync::sync_events::msc4186;

        let mut resp = msc4186::Response::new("1".to_owned());
        resp.extensions.receipts.rooms.insert(
            ruma::room_id!("!r:example.org").to_owned(),
            ruma::serde::Raw::new(&json!({ "type": "m.receipt", "content": {} }))
                .expect("raw receipt")
                .cast_unchecked(),
        );

        let wire = serde_json::to_value(super::SyncResponseWire::from(resp)).expect("serialise");
        assert!(
            wire["extensions"]["receipts"]["rooms"]
                .get("!r:example.org")
                .is_some(),
            "receipts must survive the wire mirror: {wire}"
        );
    }

    fn test_config(tmp: &TempDir) -> Config {
        Config {
            server_name: "127.0.0.1".to_string(),
            bind_addr: "127.0.0.1:0".to_string(),
            localpart: "alice".to_string(),
            storage_dir: tmp.path().to_path_buf(),
            ..Default::default()
        }
    }

    /// A throwaway `AppState` over a fresh temp-dir store. `dispatch` takes a
    /// state handle (for future server-directed commands); these tests only
    /// exercise the lifecycle arms, so the state is constructed but unused.
    async fn test_state() -> (AppState<SqliteStore>, TempDir) {
        let tmp = TempDir::new().expect("tempdir");
        let store = Arc::new(
            SqliteStore::open_in_dir(tmp.path())
                .await
                .expect("open store"),
        );
        let state = AppState::from_store(test_config(&tmp), store);
        (state, tmp)
    }

    /// Peers reach the federation router through lb's ingress, so it must not
    /// serve the Client-Server API, not even through `..` traversal.
    #[tokio::test]
    async fn federation_router_serves_no_client_api() {
        use tower::ServiceExt;
        let tmp = TempDir::new().expect("tempdir");
        let store = Arc::new(SqliteStore::open_in_dir(tmp.path()).await.expect("open"));
        let router = super::federation_router(&AppState::from_store(test_config(&tmp), store));
        for path in [
            "/_matrix/client/v3/capabilities",
            "/_matrix/federation/v1/../../client/v3/capabilities",
        ] {
            let request = axum::http::Request::get(path)
                .body(axum::body::Body::empty())
                .expect("request");
            let response = router.clone().oneshot(request).await.expect("response");
            assert_eq!(response.status(), StatusCode::NOT_FOUND, "{path}");
        }
    }

    /// `/_matrix/key/v2/server`: on a signed deployment it serves the node
    /// key under `ed25519:1` with a signature block; on a trusted network
    /// (no signer) it answers 404 — there are no keys to serve, by design.
    #[tokio::test]
    async fn server_keys_served_iff_signed_deployment() {
        use tower::ServiceExt;
        let secret = [7u8; 32];
        let signer = neutrino_event::EventSigner::new(&secret, "127.0.0.1");
        let expected_key = neutrino_event::event_id::b64_unpadded(&signer.public_key());

        let request = || {
            axum::http::Request::builder()
                .uri("/_matrix/key/v2/server")
                .body(axum::body::Body::empty())
                .expect("request")
        };

        // Signed deployment: key + signature present.
        let tmp = TempDir::new().expect("tempdir");
        let store = Arc::new(SqliteStore::open_in_dir(tmp.path()).await.expect("open"));
        let state = AppState::from_store_with_discovery(
            test_config(&tmp),
            store,
            Arc::new(DiscoveryRegistry::new()),
            EventPolicy::new(
                neutrino_event::EventSecurity::Signed {
                    signer: Arc::new(signer),
                    resolver: Arc::new(neutrino_event::NodeIdKeyResolver),
                },
                Arc::new(neutrino_event::RoomVersions::base_only()),
            ),
            None,
        );
        let response = build_router(&state)
            .oneshot(request())
            .await
            .expect("response");
        assert_eq!(response.status(), StatusCode::OK);
        let body = axum::body::to_bytes(response.into_body(), usize::MAX)
            .await
            .expect("body");
        let v: Value = serde_json::from_slice(&body).expect("json");
        assert_eq!(v["server_name"], "127.0.0.1");
        assert_eq!(
            v["verify_keys"][neutrino_event::SIGNING_KEY_ID]["key"],
            json!(expected_key)
        );
        assert!(
            v["signatures"]["127.0.0.1"][neutrino_event::SIGNING_KEY_ID].is_string(),
            "key response must be signed JSON"
        );
        assert!(v["valid_until_ts"].is_u64());

        // Trusted network: no keys exist.
        let (state, _tmp) = test_state().await;
        let response = build_router(&state)
            .oneshot(request())
            .await
            .expect("response");
        assert_eq!(response.status(), StatusCode::NOT_FOUND);
    }

    #[tokio::test]
    async fn router_bails_on_invalid_federation_proxy() {
        // A malformed proxy must fail startup, not silently degrade to direct
        // federation.
        let tmp = TempDir::new().expect("tempdir");
        let mut config = test_config(&tmp);
        config.federation_proxy = Some("not a url".to_string());
        let store = Arc::new(
            SqliteStore::open_in_dir(tmp.path())
                .await
                .expect("open store"),
        );
        let err = super::router(config, store)
            .await
            .expect_err("invalid federation_proxy must abort startup");
        assert!(
            matches!(err, super::StartupError::InvalidFederationProxy(_)),
            "got {err:?}"
        );
    }

    /// Captures event messages so the abort-guard tests can assert on what was
    /// (and wasn't) logged without pulling in `tracing-subscriber`.
    struct CapturingSubscriber(Arc<std::sync::Mutex<Vec<String>>>);

    impl tracing::Subscriber for CapturingSubscriber {
        fn enabled(&self, _: &tracing::Metadata<'_>) -> bool {
            true
        }
        fn new_span(&self, _: &tracing::span::Attributes<'_>) -> tracing::span::Id {
            tracing::span::Id::from_u64(1)
        }
        fn record(&self, _: &tracing::span::Id, _: &tracing::span::Record<'_>) {}
        fn record_follows_from(&self, _: &tracing::span::Id, _: &tracing::span::Id) {}
        fn event(&self, event: &tracing::Event<'_>) {
            struct MessageVisitor(String);
            impl tracing::field::Visit for MessageVisitor {
                fn record_debug(
                    &mut self,
                    field: &tracing::field::Field,
                    value: &dyn std::fmt::Debug,
                ) {
                    if field.name() == "message" {
                        self.0 = format!("{value:?}");
                    }
                }
            }
            let mut visitor = MessageVisitor(String::new());
            event.record(&mut visitor);
            self.0.lock().expect("capture lock").push(visitor.0);
        }
        fn enter(&self, _: &tracing::span::Id) {}
        fn exit(&self, _: &tracing::span::Id) {}
    }

    #[tokio::test]
    async fn dropped_request_logs_abort_and_completed_request_does_not() {
        use tower::ServiceExt;

        let messages = Arc::new(std::sync::Mutex::new(Vec::new()));
        let _guard = tracing::subscriber::set_default(CapturingSubscriber(messages.clone()));

        let router = axum::Router::new()
            .route(
                "/hang",
                axum::routing::get(std::future::pending::<&'static str>),
            )
            .route("/ok", axum::routing::get(|| async { "ok" }))
            .layer(axum::middleware::from_fn(super::log_aborted_requests));
        let req = |path: &str| {
            axum::extract::Request::builder()
                .uri(path)
                .body(axum::body::Body::empty())
                .expect("request")
        };

        // A request that completes must not fire the guard.
        let response = router.clone().oneshot(req("/ok")).await.expect("response");
        assert_eq!(response.status(), super::StatusCode::OK);
        assert!(
            messages
                .lock()
                .expect("capture lock")
                .iter()
                .all(|m| !m.contains("aborted")),
            "completed request must not log an abort"
        );

        // Dropping an in-flight request (client hung up mid long-poll) must.
        let mut in_flight = Box::pin(router.oneshot(req("/hang")));
        tokio::time::timeout(Duration::from_millis(50), &mut in_flight)
            .await
            .expect_err("/hang must still be in flight");
        drop(in_flight);
        assert!(
            messages
                .lock()
                .expect("capture lock")
                .iter()
                .any(|m| m.contains("request aborted by client before a response was written")),
            "dropped request must log an abort"
        );
    }

    #[tokio::test]
    async fn user_directory_search_matches_discovered_peers() {
        use neutrino_ctl::DiscoveredPeer;

        let (state, _tmp) = test_state().await;
        let reg = state.discovery();
        let mk = |dn: &str| DiscoveredPeer {
            localpart: "n".to_string(),
            display_name: dn.to_string(),
            last_seen_ms: 0,
        };
        reg.upsert("nodealice".to_string(), mk("Alice"));
        reg.upsert("nodebob".to_string(), mk("Bob"));

        let body = super::user_directory_search(
            axum::extract::State(state.clone()),
            axum::Json(super::SearchRequest {
                search_term: "ali".to_string(),
                limit: 10,
            }),
        )
        .await
        .0;

        assert_eq!(body["limited"], serde_json::json!(false));
        let results = body["results"].as_array().expect("results array");
        assert_eq!(results.len(), 1);
        // user_id is rebuilt from the peer's localpart + server_name (the key).
        assert_eq!(results[0]["user_id"], serde_json::json!("@n:nodealice"));
        assert_eq!(results[0]["display_name"], serde_json::json!("Alice"));
    }

    #[tokio::test]
    async fn user_directory_search_honours_limit_and_flags_truncation() {
        use neutrino_ctl::DiscoveredPeer;

        let (state, _tmp) = test_state().await;
        let reg = state.discovery();
        for i in 0..3 {
            reg.upsert(
                format!("node{i}"),
                DiscoveredPeer {
                    localpart: "n".to_string(),
                    display_name: format!("Peer {i}"),
                    last_seen_ms: 0,
                },
            );
        }

        let body = super::user_directory_search(
            axum::extract::State(state.clone()),
            axum::Json(super::SearchRequest {
                search_term: "peer".to_string(),
                limit: 2,
            }),
        )
        .await
        .0;

        assert_eq!(body["limited"], serde_json::json!(true));
        assert_eq!(body["results"].as_array().expect("results").len(), 2);
    }

    #[tokio::test]
    async fn profile_default_then_persisted_display_name() {
        let (state, _tmp) = test_state().await;
        // test_config: localpart "alice", server_name "127.0.0.1".
        let self_id = "@alice:127.0.0.1".to_string();

        // Unset → product default "Neutrino".
        let body = super::profile(
            axum::extract::State(state.clone()),
            axum::extract::Path(self_id.clone()),
        )
        .await
        .0;
        assert_eq!(body["displayname"], json!("Neutrino"));

        // Persist via PUT, then GET reflects it (and survives in the store).
        super::put_display_name(
            axum::extract::State(state.clone()),
            axum::extract::Path(self_id.clone()),
            axum::Json(super::SetDisplayNameRequest {
                displayname: "Zaphod".to_string(),
            }),
        )
        .await;
        let body = super::profile(
            axum::extract::State(state.clone()),
            axum::extract::Path(self_id),
        )
        .await
        .0;
        assert_eq!(body["displayname"], json!("Zaphod"));
    }

    #[tokio::test]
    async fn put_display_name_persists_and_pulses_readvertise() {
        use neutrino_store::IdentityStore;
        let (state, _tmp) = test_state().await;
        // Wire a display-name watch as the embedded path (serve) would.
        let (tx, mut rx) = super::watch::channel(String::new());
        super::lock_app(&state).display_name_tx = Some(tx);

        super::put_display_name(
            axum::extract::State(state.clone()),
            axum::extract::Path("@alice:127.0.0.1".to_string()),
            axum::Json(super::SetDisplayNameRequest {
                displayname: "Ford".to_string(),
            }),
        )
        .await;

        // Persisted in the store …
        let store = super::lock_app(&state).store.clone();
        let stored = store.get_display_name().await.expect("get");
        assert_eq!(stored, Some("Ford".to_string()));
        // … and pulsed to the re-advertise watch.
        assert!(rx.has_changed().expect("sender alive"));
        assert_eq!(*rx.borrow_and_update(), "Ford");
    }

    #[tokio::test]
    async fn profile_resolves_peer_from_registry_and_unknown_is_empty() {
        use neutrino_ctl::DiscoveredPeer;
        let (state, _tmp) = test_state().await;
        state.discovery().upsert(
            "peernode".to_string(),
            DiscoveredPeer {
                localpart: "n".to_string(),
                display_name: "Trillian".to_string(),
                last_seen_ms: 0,
            },
        );

        let body = super::profile(
            axum::extract::State(state.clone()),
            axum::extract::Path("@n:peernode".to_string()),
        )
        .await
        .0;
        assert_eq!(body["displayname"], json!("Trillian"));

        // An unknown remote user → empty profile.
        let body = super::profile(
            axum::extract::State(state.clone()),
            axum::extract::Path("@x:unknownserver".to_string()),
        )
        .await
        .0;
        assert_eq!(body, json!({}));
    }

    /// A host-owned field reaches `/profile`; entries that do not parse are
    /// dropped without losing the rest.
    #[tokio::test]
    async fn replaced_profile_field_is_served_by_profile() {
        let (state, _tmp) = test_state().await;
        let replace = Command::ReplaceProfileField {
            field: "org.matrix.msc4426.status".to_owned(),
            values: std::collections::HashMap::from([
                (
                    "@n:peernode".to_owned(),
                    r#"{"text":"12 m away","emoji":"12 m"}"#.to_owned(),
                ),
                ("@n:badjson".to_owned(), "{".to_owned()),
                ("not a user".to_owned(), "{}".to_owned()),
            ]),
        };
        assert_eq!(handle(replace, &state), ControlFlow::Continue(()));

        let body = super::profile(
            axum::extract::State(state.clone()),
            axum::extract::Path("@n:peernode".to_string()),
        )
        .await
        .0;
        assert_eq!(
            body,
            json!({ "org.matrix.msc4426.status": {"text": "12 m away", "emoji": "12 m"} })
        );
        let fields = super::lock_app(&state)
            .sync_state
            .host_profiles
            .borrow()
            .clone();
        assert_eq!(fields[&"org.matrix.msc4426.status".into()].len(), 1);
    }

    #[tokio::test]
    async fn handle_shutdown_breaks() {
        // Shutdown is the only terminal command.
        let (state, _tmp) = test_state().await;
        assert_eq!(handle(Command::Shutdown, &state), ControlFlow::Break(()));
    }

    #[tokio::test]
    async fn handle_kick_backoff_continues_and_pulses_kick() {
        // Non-terminal: the dispatch loop must keep running (Continue, not Break)
        // and must NOT fire the shutdown token. The observable effect is that the
        // shared kick signal changes, so destination tasks see the kick.
        let (state, _tmp) = test_state().await;
        let kick_rx = state.subscribe_kick();
        assert_eq!(
            handle(Command::KickBackoff, &state),
            ControlFlow::Continue(())
        );
        assert!(
            kick_rx.has_changed().expect("kick sender is alive"),
            "KickBackoff must pulse the shared kick signal"
        );
    }

    #[tokio::test]
    async fn dispatch_returns_on_shutdown() {
        let (state, _tmp) = test_state().await;
        let (tx, rx) = mpsc::unbounded_channel();
        tx.send(Command::Shutdown).unwrap();
        tokio::time::timeout(Duration::from_secs(1), dispatch(rx, state))
            .await
            .expect("dispatch must return promptly on Shutdown, not hang");
    }

    #[tokio::test]
    async fn dispatch_returns_when_all_senders_dropped() {
        let (state, _tmp) = test_state().await;
        let (tx, rx) = mpsc::unbounded_channel::<Command>();
        drop(tx);
        tokio::time::timeout(Duration::from_secs(1), dispatch(rx, state))
            .await
            .expect("dispatch must return promptly when the channel closes, not hang");
    }

    #[tokio::test]
    async fn serve_stops_when_shutdown_command_sent() {
        // End-to-end: a Shutdown command must actually drive `serve` to return
        // via the graceful-shutdown wiring — not just the dispatch helper in
        // isolation. A regression that dropped/mis-wired the receiver would hang
        // here and trip the timeout.
        //
        // We seed an outbox row destined for a silent peer so the sender supervisor
        // spawns a live per-destination task. The key regression this pins is that
        // a live sender task does NOT block `serve` from returning after
        // `Command::Shutdown`. (That the supervisor actually aborts its children
        // is pinned by `sender::tests::supervisor_returns_on_shutdown`.)
        use neutrino_event::ROOM_VERSION_ID;
        use neutrino_event::event_builder::EventBuilder;
        use neutrino_store::{EventStore, RoomStore};

        let tmp = TempDir::new().expect("tempdir");
        // No startup jitter: the per-destination task dials straight away.
        let config = Config {
            startup_jitter: Duration::ZERO,
            ..test_config(&tmp)
        };

        // Open the store and seed one outbox row to a peer that accepts the
        // connection but never answers, so the delivery attempt stays in flight.
        let silent_listener = TcpListener::bind("127.0.0.1:0").await.expect("bind silent");
        let silent_port = silent_listener.local_addr().expect("addr").port();
        let silent_peer: ruma::OwnedServerName = format!("127.0.0.1:{silent_port}")
            .parse()
            .expect("parse server name");

        let store = Arc::new(
            SqliteStore::open_in_dir(tmp.path())
                .await
                .expect("open store"),
        );
        // Build a minimal room so we can persist a message event.
        let sender: ruma::OwnedUserId = "@alice:127.0.0.1".parse().expect("user id");
        let create = EventBuilder::new(
            sender.clone(),
            "m.room.create".to_owned(),
            neutrino_event::base_version().clone(),
        )
        .state_key(String::new())
        .content(serde_json::json!({ "room_version": ROOM_VERSION_ID }))
        .build()
        .expect("build create");
        let room_id = create.room_id.clone();
        store.create_room(&create, &[]).await.expect("create_room");
        // Persist a message event to the silent peer's outbox — this is what makes
        // the sender supervisor spawn a per-destination task.
        let msg = EventBuilder::new(
            sender,
            "m.room.message".to_owned(),
            neutrino_event::base_version().clone(),
        )
        .room_id(room_id)
        .content(serde_json::json!({ "msgtype": "m.text", "body": "hi" }))
        .prev_events(vec![create.event_id])
        .build()
        .expect("build msg");
        store
            .persist_event(&msg, &[&*silent_peer])
            .await
            .expect("persist_event");

        let listener = TcpListener::bind("127.0.0.1:0").await.expect("bind");
        let (tx, rx) = mpsc::unbounded_channel();
        let server = tokio::spawn(super::serve(
            listener,
            config,
            store,
            rx,
            Arc::new(super::DiscoveryRegistry::new()),
            None,
            EventPolicy::trusted_network(),
            None,
        ));

        // The peer's inbound connection proves the supervisor spawned the
        // per-destination task and it is mid-delivery.
        let _conn = tokio::time::timeout(Duration::from_secs(5), silent_listener.accept())
            .await
            .expect("sender must dial the silent peer")
            .expect("accept");

        tx.send(Command::Shutdown).expect("send shutdown");
        let joined = tokio::time::timeout(Duration::from_secs(5), server)
            .await
            .expect("serve must return after a Shutdown command even with a live sender task");
        joined
            .expect("serve task must not panic")
            .expect("serve must return Ok after graceful shutdown");
    }

    #[test]
    fn join_rule_explicit_preset_wins_over_visibility() {
        // An explicit preset overrides visibility entirely.
        assert_eq!(
            join_rule_for(&json!({ "preset": "public_chat", "visibility": "private" })),
            "public"
        );
        assert_eq!(
            join_rule_for(&json!({ "preset": "private_chat", "visibility": "public" })),
            "invite"
        );
        assert_eq!(
            join_rule_for(&json!({ "preset": "trusted_private_chat" })),
            "invite"
        );
    }

    #[test]
    fn join_rule_derived_from_visibility_when_no_preset() {
        assert_eq!(join_rule_for(&json!({ "visibility": "public" })), "public");
        assert_eq!(join_rule_for(&json!({ "visibility": "private" })), "invite");
    }

    #[test]
    fn join_rule_defaults_to_invite() {
        // No preset, no visibility ⇒ private (invite-only), and an
        // unrecognised preset is treated conservatively as invite-only.
        assert_eq!(join_rule_for(&json!({})), "invite");
        assert_eq!(
            join_rule_for(&json!({ "preset": "weird_preset" })),
            "invite"
        );
    }

    #[test]
    fn invite_targets_skips_self_and_malformed() {
        let sender: OwnedUserId = "@alice:127.0.0.1".parse().expect("user id");
        let body = json!({
            "invite": [
                "@bob:127.0.0.1",
                "@alice:127.0.0.1", // self — skipped
                "not-a-user-id",    // malformed — skipped
                "@carol:remote.example",
                42,                 // wrong type — skipped
            ]
        });
        let targets: Vec<String> = invite_targets(&sender, &body)
            .into_iter()
            .map(|u| u.to_string())
            .collect();
        assert_eq!(targets, ["@bob:127.0.0.1", "@carol:remote.example"]);
    }

    #[test]
    fn create_content_trusted_private_chat_makes_invitees_additional_creators() {
        let sender: OwnedUserId = "@alice:127.0.0.1".parse().expect("user id");
        let version = neutrino_event::room_version::base_version();
        let invite = json!([
            "@carol:remote.example",
            "@bob:127.0.0.1",
            "@alice:127.0.0.1", // creator: never an additional creator
            "@bob:127.0.0.1",   // duplicate
        ]);

        let content = create_content(
            &sender,
            &json!({ "preset": "trusted_private_chat", "invite": invite }),
            version,
        );
        assert_eq!(content["room_version"], version.id);
        assert_eq!(
            content["additional_creators"],
            json!(["@bob:127.0.0.1", "@carol:remote.example"])
        );

        // Any other preset (or none), or the preset with nobody invited: the
        // field is absent, not an empty array.
        for body in [
            json!({ "preset": "private_chat", "invite": invite }),
            json!({ "invite": invite }),
            json!({ "preset": "trusted_private_chat" }),
            json!({ "preset": "trusted_private_chat", "invite": ["@alice:127.0.0.1"] }),
        ] {
            let content = create_content(&sender, &body, version);
            assert!(content.get("additional_creators").is_none(), "{body}");
            assert_eq!(content["room_version"], version.id);
        }
    }

    #[test]
    fn create_content_unions_client_additional_creators_with_the_preset() {
        // The preset's invitee-creators are unioned with any the client named
        // in `creation_content`, never substituted for them; malformed entries
        // and the creator itself are dropped rather than emitted (rule 1.4
        // would otherwise reject the create event outright).
        let sender: OwnedUserId = "@alice:127.0.0.1".parse().expect("user id");
        let version = neutrino_event::base_version();

        let content = create_content(
            &sender,
            &json!({
                "preset": "trusted_private_chat",
                "invite": ["@bob:remote.example"],
                "creation_content": { "additional_creators": ["@carol:remote.example"] },
            }),
            version,
        );
        assert_eq!(
            content["additional_creators"],
            json!(["@bob:remote.example", "@carol:remote.example"]),
            "both the preset's invitees and the client's entries survive"
        );

        // Honoured without the preset too, and deduped against it.
        let content = create_content(
            &sender,
            &json!({
                "creation_content": { "additional_creators": ["@carol:remote.example"] },
            }),
            version,
        );
        assert_eq!(
            content["additional_creators"],
            json!(["@carol:remote.example"])
        );
        let content = create_content(
            &sender,
            &json!({
                "preset": "trusted_private_chat",
                "invite": ["@bob:remote.example"],
                "creation_content": { "additional_creators": ["@bob:remote.example"] },
            }),
            version,
        );
        assert_eq!(
            content["additional_creators"],
            json!(["@bob:remote.example"]),
            "the union is deduplicated"
        );

        // Junk shapes and self-references never reach the event.
        for creation_content in [
            json!({ "additional_creators": ["not a user id"] }),
            json!({ "additional_creators": ["@alice:127.0.0.1"] }),
            json!({ "additional_creators": [42, null] }),
            json!({ "additional_creators": "not an array" }),
            json!({ "additional_creators": {} }),
            json!("not an object"),
        ] {
            let content = create_content(
                &sender,
                &json!({ "creation_content": creation_content }),
                version,
            );
            assert!(
                content.get("additional_creators").is_none(),
                "{creation_content}"
            );
            assert_eq!(content["room_version"], version.id);
        }
    }

    #[test]
    fn build_initial_events_trusted_private_chat_create_carries_creators() {
        // The create event must pass validation (rule 1.4) and the rest of the
        // batch must still auth against it, with `users` left empty — a remote
        // invitee is a creator before their invite is even delivered.
        let sender: OwnedUserId = "@alice:127.0.0.1".parse().expect("user id");
        let body = json!({
            "preset": "trusted_private_chat",
            "invite": ["@bob:remote.example"],
        });
        let (create, initial) = build_initial_events(
            &sender,
            &body,
            "127.0.0.1",
            "Alice",
            &EventPolicy::trusted_network(),
        )
        .expect("build initial events");
        let create_content: serde_json::Value =
            serde_json::from_str(create.content.get()).expect("create content");
        assert_eq!(
            create_content["additional_creators"],
            json!(["@bob:remote.example"])
        );
        let pl = initial
            .iter()
            .find(|e| e.event_type == "m.room.power_levels")
            .expect("power_levels present");
        let pl_content: serde_json::Value =
            serde_json::from_str(pl.content.get()).expect("pl content");
        assert_eq!(
            pl_content["users"],
            json!({}),
            "creators are never in users"
        );
    }

    #[test]
    fn build_initial_events_bakes_local_invite_only_remote_deferred() {
        // A DM-style createRoom with one local and one remote invitee: the local
        // invite member event rides the initial batch (with `is_direct`), the
        // remote one does not — `create_room` federates it via `/invite` instead.
        let sender: OwnedUserId = "@alice:127.0.0.1".parse().expect("user id");
        let body = json!({
            "is_direct": true,
            "invite": ["@bob:127.0.0.1", "@carol:remote.example"],
        });
        let (_create, initial) = build_initial_events(
            &sender,
            &body,
            "127.0.0.1",
            "Alice",
            &EventPolicy::trusted_network(),
        )
        .expect("build initial events");

        // The creator's own join carries the server-wide display name.
        let join = initial
            .iter()
            .find(|e| {
                e.event_type == "m.room.member"
                    && e.content_str("membership").as_deref() == Some("join")
            })
            .expect("creator join present");
        assert_eq!(
            serde_json::from_str::<serde_json::Value>(join.content.get())
                .expect("join content")
                .pointer("/displayname"),
            Some(&json!("Alice")),
        );

        let invites: Vec<&Event> = initial
            .iter()
            .filter(|e| {
                e.event_type == "m.room.member"
                    && e.content_str("membership").as_deref() == Some("invite")
            })
            .collect();
        assert_eq!(invites.len(), 1, "only the local invitee is baked in");
        let bob = invites[0];
        assert_eq!(bob.state_key.as_deref(), Some("@bob:127.0.0.1"));
        let content: serde_json::Value =
            serde_json::from_str(bob.content.get()).expect("content json");
        assert_eq!(content.pointer("/is_direct"), Some(&json!(true)));
        assert_eq!(
            content.pointer("/displayname"),
            Some(&json!("Alice")),
            "the local invitee carries the server-wide display name"
        );
        assert!(
            !initial
                .iter()
                .any(|e| e.state_key.as_deref() == Some("@carol:remote.example")),
            "the remote invitee must not appear in the initial batch"
        );
    }

    /// Concurrent identical createRoom requests each get their own room.
    #[tokio::test(flavor = "multi_thread", worker_threads = 8)]
    async fn concurrent_identical_create_rooms_name_distinct_rooms() {
        let (state, _tmp) = test_state().await;
        let sender: OwnedUserId = "@alice:127.0.0.1".parse().expect("user id");
        let body = json!({ "preset": "private_chat" });
        let mut requests = tokio::task::JoinSet::new();
        for _ in 0..8 {
            let (state, sender, body) = (state.clone(), sender.clone(), body.clone());
            requests.spawn(async move { super::run_create_room(&state, sender, &body).await });
        }
        let mut room_ids = std::collections::HashSet::new();
        for response in requests.join_all().await {
            assert_eq!(response.status(), StatusCode::OK);
            let bytes = axum::body::to_bytes(response.into_body(), usize::MAX)
                .await
                .expect("body");
            let body: Value = serde_json::from_slice(&bytes).expect("json");
            room_ids.insert(body["room_id"].as_str().expect("room_id").to_owned());
        }
        assert_eq!(room_ids.len(), 8);
    }

    fn initial_events_for(body: &Value) -> Result<Vec<Event>, super::CreateRoomError> {
        let sender: OwnedUserId = "@alice:127.0.0.1".parse().expect("user id");
        build_initial_events(
            &sender,
            body,
            "127.0.0.1",
            "Alice",
            &EventPolicy::trusted_network(),
        )
        .map(|(_, initial)| initial)
    }

    /// The content of the single initial event of `event_type`.
    fn initial_content(initial: &[Event], event_type: &str) -> Value {
        let mut of_type = initial.iter().filter(|e| e.event_type == event_type);
        let event = of_type.next().expect("event of type present");
        assert!(of_type.next().is_none(), "one {event_type} event");
        serde_json::from_str(event.content.get()).expect("content json")
    }

    /// Element X's private-room request: `initial_state` overrides the
    /// preset's history visibility and join rule, and the types neutrino does
    /// not implement are ignored.
    #[test]
    fn build_initial_events_honours_initial_state_for_implemented_types() {
        let initial = initial_events_for(&json!({
            "preset": "private_chat",
            "initial_state": [
                { "type": "m.room.encryption", "state_key": "", "content": { "algorithm": "m.megolm.v1.aes-sha2" } },
                { "type": "m.room.join_rules", "state_key": "", "content": { "join_rule": "public" } },
                { "type": "m.room.history_visibility", "state_key": "", "content": { "history_visibility": "invited" } },
            ],
        }))
        .expect("build initial events");

        assert_eq!(
            initial_content(&initial, "m.room.history_visibility"),
            json!({ "history_visibility": "invited" })
        );
        assert_eq!(
            initial_content(&initial, "m.room.join_rules"),
            json!({ "join_rule": "public" })
        );
        assert!(!initial.iter().any(|e| e.event_type == "m.room.encryption"));
    }

    #[test]
    fn build_initial_events_name_key_overrides_initial_state() {
        let initial = initial_events_for(&json!({
            "name": "from key",
            "initial_state": [
                { "type": "m.room.name", "state_key": "", "content": { "name": "from state" } },
                { "type": "m.room.topic", "state_key": "", "content": { "topic": "from state" } },
            ],
        }))
        .expect("build initial events");

        assert_eq!(
            initial_content(&initial, "m.room.name"),
            json!({ "name": "from key" })
        );
        assert_eq!(
            initial_content(&initial, "m.room.topic"),
            json!({ "topic": "from state" })
        );
    }

    #[test]
    fn build_initial_events_rejects_malformed_initial_state() {
        let err = initial_events_for(&json!({
            "initial_state": [
                { "type": "m.room.history_visibility", "state_key": "", "content": { "history_visibility": 7 } },
            ],
        }))
        .expect_err("malformed content");

        assert_eq!(err.status(), (StatusCode::BAD_REQUEST, "M_BAD_JSON"));
    }

    /// v12 forbids naming a creator in power levels' `users`, so the auth
    /// rules reject this content and the room is not created.
    #[test]
    fn build_initial_events_refuses_rejected_initial_state() {
        let err = initial_events_for(&json!({
            "initial_state": [
                { "type": "m.room.power_levels", "state_key": "", "content": { "users": { "@alice:127.0.0.1": 100 } } },
            ],
        }))
        .expect_err("creator named in users");

        assert!(matches!(err, super::CreateRoomError::Rejected(_)), "{err}");
        assert_eq!(
            err.status(),
            (StatusCode::BAD_REQUEST, "M_INVALID_ROOM_STATE")
        );
    }

    #[test]
    fn build_initial_events_honours_a_restricted_join_rule() {
        let join_rules = json!({
            "join_rule": "restricted",
            "allow": [{ "type": "m.room_membership", "room_id": "!allowed:127.0.0.1" }],
        });
        let initial = initial_events_for(&json!({
            "initial_state": [
                { "type": "m.room.join_rules", "state_key": "", "content": join_rules },
            ],
        }))
        .expect("restricted join rule");

        assert_eq!(initial_content(&initial, "m.room.join_rules"), join_rules);
    }

    /// Every honoured type has an empty state key, so an entry naming another
    /// is malformed rather than applied to the empty one.
    #[test]
    fn build_initial_events_rejects_a_non_empty_state_key() {
        let err = initial_events_for(&json!({
            "initial_state": [
                { "type": "m.room.power_levels", "state_key": "x", "content": {} },
            ],
        }))
        .expect_err("non-empty state key");

        assert_eq!(err.status(), (StatusCode::BAD_REQUEST, "M_BAD_JSON"));
    }

    #[test]
    fn build_initial_events_takes_the_last_initial_state_entry_of_a_type() {
        let initial = initial_events_for(&json!({
            "initial_state": [
                { "type": "m.room.topic", "state_key": "", "content": { "topic": "first" } },
                { "type": "m.room.topic", "state_key": "", "content": { "topic": "second" } },
            ],
        }))
        .expect("build initial events");

        assert_eq!(
            initial_content(&initial, "m.room.topic"),
            json!({ "topic": "second" })
        );
    }

    #[test]
    fn create_content_sets_the_room_type_from_creation_content() {
        let sender: OwnedUserId = "@alice:127.0.0.1".parse().expect("user id");
        let version = neutrino_event::room_version::base_version();

        let content = create_content(
            &sender,
            &json!({ "creation_content": { "type": "m.space" } }),
            version,
        );
        assert_eq!(content["type"], "m.space");

        for creation_content in [json!({}), json!({ "type": 7 })] {
            let content = create_content(
                &sender,
                &json!({ "creation_content": creation_content }),
                version,
            );
            assert!(content.get("type").is_none(), "{creation_content}");
        }
    }

    /// Each top-level key of the override replaces the default's; the other
    /// defaults are kept.
    #[test]
    fn build_initial_events_applies_power_level_content_override() {
        let initial = initial_events_for(&json!({
            "power_level_content_override": {
                "users": { "@bob:127.0.0.1": 100 },
                "events": { "m.room.topic": 0 },
            },
        }))
        .expect("build initial events");

        let content = initial_content(&initial, "m.room.power_levels");
        assert_eq!(content["users"], json!({ "@bob:127.0.0.1": 100 }));
        assert_eq!(content["events"], json!({ "m.room.topic": 0 }));
        assert_eq!(content["ban"], 50);
    }

    #[test]
    fn build_initial_events_initial_state_power_levels_replace_the_override() {
        let initial = initial_events_for(&json!({
            "power_level_content_override": { "ban": 0 },
            "initial_state": [
                { "type": "m.room.power_levels", "state_key": "", "content": { "kick": 0 } },
            ],
        }))
        .expect("build initial events");

        assert_eq!(
            initial_content(&initial, "m.room.power_levels"),
            json!({ "kick": 0 })
        );
    }

    #[test]
    fn build_initial_events_refuses_an_override_naming_the_creator() {
        let err = initial_events_for(&json!({
            "power_level_content_override": { "users": { "@alice:127.0.0.1": 100 } },
        }))
        .expect_err("creator named in users");

        assert_eq!(
            err.status(),
            (StatusCode::BAD_REQUEST, "M_INVALID_ROOM_STATE")
        );
    }

    #[test]
    fn build_initial_events_rejects_a_malformed_override() {
        for power_level_content_override in [json!("x"), json!({ "ban": "high" })] {
            let err = initial_events_for(&json!({
                "power_level_content_override": power_level_content_override,
            }))
            .expect_err("malformed override");

            assert_eq!(
                err.status(),
                (StatusCode::BAD_REQUEST, "M_BAD_JSON"),
                "{power_level_content_override}"
            );
        }
    }
}
