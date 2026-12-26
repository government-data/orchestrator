//! A module's chains left on the core's flow (quality decision 0118): the
//! ones started before the module declared its own flows, or while it fell
//! back to the core's, carry no labels and count on no task of its. The
//! module reads them ([`PgStore::core_flow_strays`]), says which of its
//! flows each belongs to, and [`PgStore::adopt_strays`] moves the chain and
//! every run of it there, with the labels the module gives.

use chrono::{DateTime, Utc};
use serde_json::Value;
use sqlx::Row;

use crate::{PgStore, StoreError};

/// A finished chain on the core's flow with no labels: its steps' kinds and
/// the `dataset`, `source` and `cut` their parameters name.
#[derive(Debug, Clone, PartialEq)]
pub struct Stray {
    pub chain_id: String,
    pub created_at: DateTime<Utc>,
    /// `[{"kind", "dataset"?, "source"?, "cut"?}]`, in order.
    pub steps: Vec<Value>,
}

/// A stray chain the module claims: its flow's key and the labels it gets.
#[derive(Debug, Clone, PartialEq)]
pub struct StrayClaim {
    pub chain_id: String,
    pub key: String,
    pub labels: Value,
}

/// A step as a stray lists it: the kind and the texts the module routes on.
fn step(s: &Value) -> Value {
    let mut out = serde_json::Map::new();
    if let Some(k) = s.get("kind").and_then(Value::as_str) {
        out.insert("kind".into(), Value::from(k));
    }
    for name in ["dataset", "source", "cut"] {
        if let Some(v) = s
            .get("parameters")
            .and_then(|p| p.get(name))
            .and_then(Value::as_str)
        {
            out.insert(name.into(), Value::from(v));
        }
    }
    Value::Object(out)
}

impl PgStore {
    /// Up to `limit` finished chains on the core's flow with no labels,
    /// oldest first, created after `after` (`(created_at, id)` of the last
    /// one read). None while there is no core flow.
    pub async fn core_flow_strays(
        &self,
        after: Option<(DateTime<Utc>, String)>,
        limit: u32,
    ) -> Result<Vec<Stray>, StoreError> {
        let (at, id) = after.unzip();
        let rows = sqlx::query(
            "SELECT c.id::text AS id, c.created_at, c.steps FROM chains c, settings s
              WHERE c.flow_id = s.core_flow_id AND c.labels = '{}'::jsonb
                AND c.state <> 'running'
                AND ($1::timestamptz IS NULL OR (c.created_at, c.id) > ($1, $2::uuid))
              ORDER BY c.created_at, c.id LIMIT $3",
        )
        .bind(at)
        .bind(id)
        .bind(i64::from(limit))
        .fetch_all(&self.pool)
        .await?;
        rows.iter()
            .map(|r| {
                let steps: Value = r.try_get("steps")?;
                Ok(Stray {
                    chain_id: r.try_get("id")?,
                    created_at: r.try_get("created_at")?,
                    steps: steps
                        .as_array()
                        .map_or_else(Vec::new, |a| a.iter().map(step).collect()),
                })
            })
            .collect()
    }

    /// Moves each claimed chain, still a stray, and its runs to the flow
    /// `owner` keeps by its key, with its labels; one transaction. A claim
    /// naming a flow the owner does not keep, or a chain no longer a stray,
    /// is left out. The number moved.
    pub async fn adopt_strays(
        &self,
        owner: &str,
        claims: &[StrayClaim],
    ) -> Result<u32, StoreError> {
        let mut tx = self.pool.begin().await?;
        let mut moved = 0u32;
        for c in claims {
            let flow: Option<String> = sqlx::query_scalar(
                "SELECT id::text FROM flows WHERE owner = $1 AND owner_key = $2",
            )
            .bind(owner)
            .bind(&c.key)
            .fetch_optional(&mut *tx)
            .await?;
            let Some(flow) = flow else { continue };
            let labels = if c.labels.is_object() {
                c.labels.clone()
            } else {
                serde_json::json!({})
            };
            let took = sqlx::query(
                "UPDATE chains c SET flow_id = $2::uuid, labels = $3
                   FROM settings s
                  WHERE c.id = $1::uuid AND c.flow_id = s.core_flow_id
                    AND c.labels = '{}'::jsonb AND c.state <> 'running'",
            )
            .bind(&c.chain_id)
            .bind(&flow)
            .bind(&labels)
            .execute(&mut *tx)
            .await?
            .rows_affected();
            if took == 0 {
                continue;
            }
            sqlx::query("UPDATE runs SET flow_id = $2::uuid WHERE chain_id = $1::uuid")
                .bind(&c.chain_id)
                .bind(&flow)
                .execute(&mut *tx)
                .await?;
            moved = moved.saturating_add(1);
        }
        tx.commit().await?;
        Ok(moved)
    }
}
