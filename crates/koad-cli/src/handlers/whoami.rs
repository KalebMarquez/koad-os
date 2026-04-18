use crate::db::KoadDB;
use anyhow::Result;
use chrono::{DateTime, Utc};
use fred::interfaces::HashesInterface;
use koad_core::config::KoadConfig;
use koad_core::utils::redis::RedisClient;
use serde::Deserialize;
use std::env;

/// Matches the lease record format written by CitadelSessionService::create_lease.
#[derive(Debug, Deserialize)]
struct LeaseRecord {
    agent_name: String,
    body_id: String,
    session_id: String,
    level: String,
    expires_at: DateTime<Utc>,
    #[allow(dead_code)]
    token: String,
}

impl LeaseRecord {
    fn is_alive(&self) -> bool {
        Utc::now() < self.expires_at
    }
}

pub async fn handle_whoami(config: &KoadConfig, _db: &KoadDB) -> Result<()> {
    let session_id = env::var("KOAD_SESSION_ID").unwrap_or_default();
    let body_id = env::var("KOAD_BODY_ID").unwrap_or_default();
    let agent_name = env::var("KOAD_AGENT_NAME").unwrap_or_default();

    let redis_client = RedisClient::new(&config.home.to_string_lossy(), false).await?;

    // 1. Direct SID lookup against the Citadel lease record format
    if !session_id.is_empty() {
        let session_key = format!("koad:session:{}", session_id);
        let res: Option<String> = redis_client.pool.hget("koad:state", &session_key).await?;
        if let Some(data) = res {
            if let Ok(lease) = serde_json::from_str::<LeaseRecord>(&data) {
                if lease.is_alive() {
                    print_tethered(config, &lease);
                    return Ok(());
                } else {
                    println!("\x1b[33m[EXPIRED]\x1b[0m Session {} has expired.", session_id);
                }
            }
        }
    }

    // 2. Body ID scan fallback
    if !body_id.is_empty() {
        let all_state: std::collections::HashMap<String, String> =
            redis_client.pool.hgetall("koad:state").await?;
        for (key, val) in all_state {
            if key.starts_with("koad:session:") {
                if let Ok(lease) = serde_json::from_str::<LeaseRecord>(&val) {
                    if lease.body_id == body_id && lease.is_alive() {
                        print_tethered(config, &lease);
                        return Ok(());
                    }
                }
            }
        }
    }

    if !session_id.is_empty() {
        println!("\x1b[33m[Warning] KOAD_SESSION_ID is set but no matching active session was found in the Citadel.\x1b[0m");
    }

    // Fallback: resolve from env or config
    let name = if !agent_name.is_empty() {
        agent_name
    } else {
        config.identities.keys().next().cloned().unwrap_or_else(|| "unknown".to_string())
    };

    if let Some(id) = config.identities.get(&name.to_lowercase()).or_else(|| config.identities.values().next()) {
        println!(
            "\x1b[33m[NOT_TETHERED]\x1b[0m (Using local config)\nIdentity: {} [{}]\nBio:      {}",
            id.name, id.role, id.bio
        );
    } else {
        println!("\x1b[33m[NOT_TETHERED]\x1b[0m No identities found in config.");
    }

    Ok(())
}

fn print_tethered(config: &KoadConfig, lease: &LeaseRecord) {
    let identity = config.identities.get(&lease.agent_name.to_lowercase());
    let role = identity.map(|i| i.role.as_str()).unwrap_or("Unknown Role");
    let rank = identity.map(|i| i.rank.as_str()).unwrap_or("Unknown");
    let bio = identity.map(|i| i.bio.as_str()).unwrap_or("Active KoadOS Agent");

    println!(
        "\x1b[32m[TETHERED]\x1b[0m\nIdentity: {} [{}]\nRank:     {}\nBio:      {}\nSession:  {}\nBody:     {}\nLevel:    {}\nExpires:  {}",
        lease.agent_name,
        role,
        rank,
        bio,
        lease.session_id,
        lease.body_id,
        lease.level,
        lease.expires_at.format("%Y-%m-%d %H:%M:%S UTC"),
    );
}
