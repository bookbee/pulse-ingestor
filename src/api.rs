//! The consumer API, for Meta Pulse (D6): create, list, read, change, pause,
//! resume and delete consumers.
//!
//! | Method and path                       | Does                                       |
//! | ------------------------------------- | ------------------------------------------ |
//! | `GET /v1/consumers`                   | Every definition, with its local status    |
//! | `POST /v1/consumers`                  | Create (201); 409 if the id or prefix is taken |
//! | `GET /v1/consumers/{id}`              | One definition, local status and group lag |
//! | `PATCH /v1/consumers/{id}`            | Change `idle_ms`, `max_age_ms`, `state`    |
//! | `DELETE /v1/consumers/{id}`           | Delete (204). Staged objects are kept      |
//! | `POST /v1/consumers/{id}/pause`       | Stop consuming; offsets stay where they are |
//! | `POST /v1/consumers/{id}/resume`      | Consume again from the committed offsets   |
//!
//! Every request needs the `X-API-Key` header, compared in constant time.
//! Until this instance has loaded the definitions, every request gets 503.
//! Errors are JSON: `{"error": "...", "details": ["..."]}`.
//!
//! # Lag is the group's, not this instance's
//!
//! `GET /v1/consumers/{id}` reads the group's committed offsets and the
//! topic's watermarks from the brokers, so the lag is the same whichever
//! instance answers. `local` describes only the answering instance.
//!
//! # Concurrent writes
//!
//! Definitions are last-write-wins ([`crate::store`]). After writing, the API
//! reads the definition back; if another write to the same id landed in
//! between, it answers 409 with the definition that won.

use std::sync::{Arc, OnceLock};
use std::time::Duration;

use axum::extract::{Path, Request, State};
use axum::http::StatusCode;
use axum::middleware::{self, Next};
use axum::response::{IntoResponse, Response};
use axum::routing::{get, post};
use axum::{Json, Router};
use rdkafka::consumer::{BaseConsumer, Consumer as _};
use rdkafka::topic_partition_list::{Offset, TopicPartitionList};
use serde::Serialize;
use serde_json::{Value, json};
use subtle::ConstantTimeEq as _;
use tracing::{info, warn};

use crate::config::Secret;
use crate::consumers::{ConsumerDef, ConsumerState, Defaults, NewConsumer};
use crate::kafka::KafkaConnection;
use crate::store::ConsumerStore;
use crate::supervisor::{LocalStatus, Statuses};

const LAG_TIMEOUT: Duration = Duration::from_secs(5);

/// What the handlers share.
pub struct Api {
    /// Set once the definitions are loaded; see [`Api::store`].
    pub store: OnceLock<Arc<ConsumerStore>>,
    pub statuses: Arc<Statuses>,
    pub defaults: Defaults,
    pub kafka: KafkaConnection,
    pub api_key: Secret,
}

impl Api {
    fn store(&self) -> ApiResult<&ConsumerStore> {
        self.store.get().map(AsRef::as_ref).ok_or_else(|| {
            ApiError::new(
                StatusCode::SERVICE_UNAVAILABLE,
                "consumer definitions are still loading",
            )
        })
    }
}

/// The `/v1` routes, behind the API key.
pub fn routes(api: Arc<Api>) -> Router {
    Router::new()
        .route("/v1/consumers", get(list).post(create))
        .route("/v1/consumers/{id}", get(read).patch(update).delete(remove))
        .route("/v1/consumers/{id}/pause", post(pause))
        .route("/v1/consumers/{id}/resume", post(resume))
        .route_layer(middleware::from_fn_with_state(
            Arc::clone(&api),
            authenticate,
        ))
        .with_state(api)
}

async fn authenticate(State(api): State<Arc<Api>>, req: Request, next: Next) -> Response {
    let given = req
        .headers()
        .get("x-api-key")
        .map(axum::http::HeaderValue::as_bytes);
    match given {
        Some(key) if bool::from(key.ct_eq(api.api_key.expose().as_bytes())) => next.run(req).await,
        _ => ApiError::new(StatusCode::UNAUTHORIZED, "missing or wrong X-API-Key").into_response(),
    }
}

/// A JSON error response.
#[derive(Debug)]
struct ApiError {
    status: StatusCode,
    error: String,
    details: Vec<String>,
}

impl ApiError {
    fn new(status: StatusCode, error: impl Into<String>) -> Self {
        Self {
            status,
            error: error.into(),
            details: Vec::new(),
        }
    }

    fn invalid(details: Vec<String>) -> Self {
        Self {
            status: StatusCode::UNPROCESSABLE_ENTITY,
            error: "invalid consumer definition".to_owned(),
            details,
        }
    }

    fn not_found(id: &str) -> Self {
        Self::new(StatusCode::NOT_FOUND, format!("no consumer {id:?}"))
    }

    fn store(e: &anyhow::Error) -> Self {
        warn!(error = %format!("{e:#}"), "definition store write failed");
        Self::new(
            StatusCode::SERVICE_UNAVAILABLE,
            format!("could not write the definition: {e:#}"),
        )
    }
}

impl IntoResponse for ApiError {
    fn into_response(self) -> Response {
        let body = json!({ "error": self.error, "details": self.details });
        (self.status, Json(body)).into_response()
    }
}

type ApiResult<T> = Result<T, ApiError>;

/// A definition with this instance's view of it.
#[derive(Serialize)]
struct ConsumerView {
    #[serde(flatten)]
    def: ConsumerDef,
    group: String,
    /// `null` when the consumer is not running on this instance (paused, or
    /// not yet started).
    local: Option<LocalStatus>,
    #[serde(skip_serializing_if = "Option::is_none")]
    lag: Option<Value>,
}

fn view(api: &Api, def: ConsumerDef) -> ConsumerView {
    ConsumerView {
        group: def.group(),
        local: api.statuses.get(&def.id),
        lag: None,
        def,
    }
}

async fn list(State(api): State<Arc<Api>>) -> ApiResult<Json<Vec<ConsumerView>>> {
    let defs = api.store()?.list();
    Ok(Json(defs.into_iter().map(|d| view(&api, d)).collect()))
}

async fn read(
    State(api): State<Arc<Api>>,
    Path(id): Path<String>,
) -> ApiResult<Json<ConsumerView>> {
    let def = api
        .store()?
        .get(&id)
        .ok_or_else(|| ApiError::not_found(&id))?;
    let lag = match group_lag(&api.kafka, &def.group(), &def.topic).await {
        Ok(lag) => lag,
        Err(e) => json!({ "error": format!("{e:#}") }),
    };
    let mut v = view(&api, def);
    v.lag = Some(lag);
    Ok(Json(v))
}

async fn create(
    State(api): State<Arc<Api>>,
    body: Result<Json<NewConsumer>, axum::extract::rejection::JsonRejection>,
) -> ApiResult<(StatusCode, Json<ConsumerView>)> {
    let Json(new) = body.map_err(|e| ApiError::invalid(vec![e.body_text()]))?;
    let def = new.into_def(&api.defaults);
    let problems = def.problems();
    if !problems.is_empty() {
        return Err(ApiError::invalid(problems));
    }
    if api.store()?.get(&def.id).is_some() {
        return Err(ApiError::new(
            StatusCode::CONFLICT,
            format!("consumer {:?} already exists", def.id),
        ));
    }
    if let Some(other) = api
        .store()?
        .list()
        .into_iter()
        .find(|d| d.bucket == def.bucket && d.prefix == def.prefix)
    {
        return Err(ApiError::new(
            StatusCode::CONFLICT,
            format!(
                "gs://{}/{} is already written by consumer {:?}; two consumers on one prefix \
                 would overwrite each other's objects",
                def.bucket, def.prefix, other.id
            ),
        ));
    }
    let def = write(&api, def).await?;
    info!(consumer = %def.id, topic = %def.topic, "consumer created");
    Ok((StatusCode::CREATED, Json(view(&api, def))))
}

async fn update(
    State(api): State<Arc<Api>>,
    Path(id): Path<String>,
    body: Result<Json<Value>, axum::extract::rejection::JsonRejection>,
) -> ApiResult<Json<ConsumerView>> {
    let Json(body) = body.map_err(|e| ApiError::invalid(vec![e.body_text()]))?;
    let Value::Object(patch) = body else {
        return Err(ApiError::invalid(vec![
            "the body must be a JSON object".to_owned(),
        ]));
    };
    let current = api
        .store()?
        .get(&id)
        .ok_or_else(|| ApiError::not_found(&id))?;
    let next = current.patched(&patch).map_err(ApiError::invalid)?;
    if next == current {
        return Ok(Json(view(&api, current)));
    }
    let def = write(&api, next).await?;
    info!(consumer = %id, "consumer updated");
    Ok(Json(view(&api, def)))
}

async fn set_state(api: &Api, id: &str, state: ConsumerState) -> ApiResult<Json<ConsumerView>> {
    let mut def = api
        .store()?
        .get(id)
        .ok_or_else(|| ApiError::not_found(id))?;
    if def.state != state {
        def.state = state;
        def = write(api, def).await?;
        info!(consumer = %id, ?state, "consumer state changed");
    }
    Ok(Json(view(api, def)))
}

async fn pause(
    State(api): State<Arc<Api>>,
    Path(id): Path<String>,
) -> ApiResult<Json<ConsumerView>> {
    set_state(&api, &id, ConsumerState::Paused).await
}

async fn resume(
    State(api): State<Arc<Api>>,
    Path(id): Path<String>,
) -> ApiResult<Json<ConsumerView>> {
    set_state(&api, &id, ConsumerState::Active).await
}

async fn remove(State(api): State<Arc<Api>>, Path(id): Path<String>) -> ApiResult<StatusCode> {
    if api.store()?.get(&id).is_none() {
        return Err(ApiError::not_found(&id));
    }
    api.store()?
        .delete(&id)
        .await
        .map_err(|e| ApiError::store(&e))?;
    info!(consumer = %id, "consumer deleted");
    Ok(StatusCode::NO_CONTENT)
}

/// Write, then read back. See "Concurrent writes".
async fn write(api: &Api, def: ConsumerDef) -> ApiResult<ConsumerDef> {
    api.store()?
        .put(&def)
        .await
        .map_err(|e| ApiError::store(&e))?;
    match api.store()?.get(&def.id) {
        Some(applied) if applied == def => Ok(applied),
        winner => Err(ApiError {
            status: StatusCode::CONFLICT,
            error: format!(
                "another write to consumer {:?} landed at the same time; this one did not take effect",
                def.id
            ),
            details: vec![serde_json::to_string(&winner).unwrap_or_default()],
        }),
    }
}

/// The group's lag per partition, from the brokers.
async fn group_lag(kafka: &KafkaConnection, group: &str, topic: &str) -> anyhow::Result<Value> {
    let client: BaseConsumer = kafka
        .client_config()
        // Reading a group's committed offsets does not join it.
        .set("group.id", group)
        .set("enable.auto.commit", "false")
        .create()?;
    let topic = topic.to_owned();
    tokio::task::spawn_blocking(move || -> anyhow::Result<Value> {
        let md = client.fetch_metadata(Some(&topic), LAG_TIMEOUT)?;
        let partitions: Vec<i32> = md
            .topics()
            .iter()
            .filter(|t| t.name() == topic && t.error().is_none())
            .flat_map(|t| {
                t.partitions()
                    .iter()
                    .map(rdkafka::metadata::MetadataPartition::id)
            })
            .collect();
        if partitions.is_empty() {
            anyhow::bail!("topic {topic:?} not found");
        }
        let mut tpl = TopicPartitionList::new();
        for p in &partitions {
            tpl.add_partition(&topic, *p);
        }
        let committed = client.committed_offsets(tpl, LAG_TIMEOUT)?;
        let mut rows = Vec::new();
        let mut total = 0_i64;
        for e in committed.elements() {
            let (low, high) = client.fetch_watermarks(&topic, e.partition(), LAG_TIMEOUT)?;
            let committed = match e.offset() {
                Offset::Offset(o) => Some(o),
                _ => None,
            };
            let lag = (high - committed.unwrap_or(low)).max(0);
            total += lag;
            rows.push(json!({
                "partition": e.partition(),
                "low": low,
                "high": high,
                "committed": committed,
                "lag": lag,
            }));
        }
        Ok(json!({ "total": total, "partitions": rows }))
    })
    .await?
}
