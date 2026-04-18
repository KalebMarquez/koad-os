use anyhow::{Context, Result};
use r2d2::Pool;
use r2d2_sqlite::SqliteConnectionManager;
use rusqlite::{params, OptionalExtension};
use std::path::Path;

pub struct IdentityRecord {
    pub id: String,
    pub name: String,
    pub bio: String,
    pub tier: i32,
}

pub type ProjectRecord = (i32, String, String, String, String);

pub struct KoadDB {
    pub pool: Pool<SqliteConnectionManager>,
}

impl KoadDB {
    pub fn new(path: &Path) -> Result<Self> {
        if let Some(parent) = path.parent() {
            std::fs::create_dir_all(parent).context("Failed to create DB directory")?;
        }
        let manager = SqliteConnectionManager::file(path);
        let pool = r2d2::Pool::new(manager).context("Failed to create DB pool.")?;
        let db = Self { pool };
        db.init_schema()?;
        Ok(db)
    }

    fn init_schema(&self) -> Result<()> {
        let conn = self.get_conn()?;
        conn.execute_batch(
            "CREATE TABLE IF NOT EXISTS knowledge (
                id          INTEGER PRIMARY KEY AUTOINCREMENT,
                category    TEXT NOT NULL,
                content     TEXT NOT NULL,
                tags        TEXT NOT NULL DEFAULT '',
                timestamp   TEXT NOT NULL,
                origin_agent TEXT NOT NULL DEFAULT 'unknown'
            );
            CREATE INDEX IF NOT EXISTS idx_knowledge_category ON knowledge(category);
            CREATE INDEX IF NOT EXISTS idx_knowledge_agent ON knowledge(origin_agent);",
        )
        .context("Failed to initialize schema")?;
        Ok(())
    }

    pub fn get_conn(&self) -> Result<r2d2::PooledConnection<SqliteConnectionManager>> {
        self.pool.get().context("Failed to get DB connection.")
    }

    pub fn get_identity(&self, id: &str) -> Result<Option<IdentityRecord>> {
        let conn = self.get_conn()?;
        let mut stmt =
            conn.prepare("SELECT id, name, bio, tier FROM identities WHERE id = ?1 OR name = ?1")?;
        let mut rows = stmt.query(params![id])?;
        if let Some(row) = rows.next()? {
            Ok(Some(IdentityRecord {
                id: row.get(0)?,
                name: row.get(1)?,
                bio: row.get(2)?,
                tier: row.get(3)?,
            }))
        } else {
            Ok(None)
        }
    }

    pub fn verify_role(&self, identity_id: &str, role: &str) -> Result<bool> {
        let conn = self.get_conn()?;
        let mut stmt = conn
            .prepare("SELECT count(*) FROM identity_roles WHERE identity_id = ?1 AND role = ?2")?;
        let count: i32 = stmt.query_row(params![identity_id, role], |r| r.get(0))?;
        Ok(count > 0)
    }

    pub fn get_primary_role(&self, identity_id: &str) -> Result<Option<String>> {
        let conn = self.get_conn()?;
        let mut stmt = conn.prepare("SELECT role FROM identity_roles WHERE identity_id = ?1")?;
        let rows = stmt.query_map(params![identity_id], |row| row.get::<_, String>(0))?;

        let mut roles = Vec::new();
        for r in rows {
            roles.push(r?);
        }

        if roles.is_empty() {
            return Ok(None);
        }

        let standard_tiers = vec!["admin", "pm", "officer", "crew"];
        for tier in standard_tiers {
            if roles.contains(&tier.to_string()) {
                return Ok(Some(tier.to_string()));
            }
        }

        Ok(Some(roles[0].clone()))
    }

    pub fn remember(
        &self,
        category: &str,
        text: &str,
        tags: Option<String>,
        _tier: i32,
        agent: &str,
    ) -> Result<()> {
        let conn = self.get_conn()?;
        conn.execute(
            "INSERT INTO knowledge (category, content, tags, timestamp, origin_agent) VALUES (?1, ?2, ?3, ?4, ?5)",
            params![category, text, tags, chrono::Utc::now().to_rfc3339(), agent],
        )?;
        Ok(())
    }

    pub fn query_knowledge(
        &self,
        term: &str,
        limit: usize,
        agent_filter: Option<&str>,
    ) -> Result<Vec<(String, String, String, String)>> {
        let conn = self.get_conn()?;
        let search_pattern = format!("%{}%", term);
        let limit_i64 = limit as i64;

        if let Some(agent) = agent_filter {
            let mut stmt = conn.prepare("SELECT category, content, tags, origin_agent FROM knowledge WHERE (content LIKE ?1 OR tags LIKE ?1 OR origin_agent = ?2) AND (origin_agent = ?2 OR ?1 = '%%') ORDER BY timestamp DESC LIMIT ?3")?;
            let rows = stmt.query_map(params![search_pattern, agent, limit_i64], |row| {
                Ok((
                    row.get(0)?,
                    row.get(1)?,
                    row.get(2).unwrap_or_else(|_| "".to_string()),
                    row.get(3)?,
                ))
            })?;
            let mut results = Vec::new();
            for r in rows {
                results.push(r?);
            }
            Ok(results)
        } else {
            let mut stmt = conn.prepare("SELECT category, content, tags, origin_agent FROM knowledge WHERE content LIKE ?1 OR tags LIKE ?1 ORDER BY timestamp DESC LIMIT ?2")?;
            let rows = stmt.query_map(params![search_pattern, limit_i64], |row| {
                Ok((
                    row.get(0)?,
                    row.get(1)?,
                    row.get(2).unwrap_or_else(|_| "".to_string()),
                    row.get(3)?,
                ))
            })?;
            let mut results = Vec::new();
            for r in rows {
                results.push(r?);
            }
            Ok(results)
        }
    }

    pub fn get_spec(&self) -> Result<Option<(String, String, String, String)>> {
        let conn = self.get_conn()?;
        let mut stmt =
            conn.prepare("SELECT title, description, status, priority FROM active_spec LIMIT 1")?;
        let res = stmt
            .query_row([], |r| Ok((r.get(0)?, r.get(1)?, r.get(2)?, r.get(3)?)))
            .ok();
        Ok(res)
    }

    pub fn list_projects(&self) -> Result<Vec<ProjectRecord>> {
        let conn = self.get_conn()?;
        let mut stmt = conn.prepare("SELECT id, name, path, branch, health FROM projects")?;
        let rows = stmt.query_map([], |row| {
            Ok((
                row.get(0)?,
                row.get(1)?,
                row.get(2)?,
                row.get(3)?,
                row.get(4)?,
            ))
        })?;
        let mut results = Vec::new();
        for r in rows {
            results.push(r?);
        }
        Ok(results)
    }

    pub fn query(
        &self,
        term: &str,
        limit: usize,
        _agent: Option<&str>,
    ) -> Result<Vec<(i32, String, String, String)>> {
        let conn = self.get_conn()?;
        let mut stmt = conn.prepare(
            "SELECT id, category, content, tags FROM knowledge WHERE content LIKE ?1 LIMIT ?2",
        )?;
        let rows = stmt.query_map(params![format!("%{}%", term), limit as i64], |row| {
            Ok((row.get(0)?, row.get(1)?, row.get(2)?, row.get(3)?))
        })?;
        let mut results = Vec::new();
        for r in rows {
            results.push(r?);
        }
        Ok(results)
    }

    pub fn get_ponderings(&self, limit: usize) -> Result<Vec<String>> {
        let conn = self.get_conn()?;
        let mut stmt = conn.prepare("SELECT content FROM knowledge WHERE category = 'pondering' ORDER BY timestamp DESC LIMIT ?1")?;
        let rows = stmt.query_map(params![limit as i64], |row| row.get(0))?;
        let mut results = Vec::new();
        for r in rows {
            results.push(r?);
        }
        Ok(results)
    }

    pub fn get_notes(&self, limit: usize) -> Result<Vec<(i32, String, String)>> {
        let conn = self.get_conn()?;
        let mut stmt = conn.prepare("SELECT id, content, timestamp FROM knowledge WHERE category = 'note' ORDER BY timestamp DESC LIMIT ?1")?;
        let rows = stmt.query_map(params![limit as i64], |row| {
            Ok((row.get(0)?, row.get(1)?, row.get(2)?))
        })?;
        let mut results = Vec::new();
        for r in rows {
            results.push(r?);
        }
        Ok(results)
    }

    pub fn get_recent_brainstorms(&self, limit: usize) -> Result<Vec<(String, String, String)>> {
        let conn = self.get_conn()?;
        let mut stmt = conn.prepare("SELECT content, category, timestamp FROM knowledge WHERE category LIKE 'brainstorm%' ORDER BY timestamp DESC LIMIT ?1")?;
        let rows = stmt.query_map(params![limit as i64], |row| {
            Ok((row.get(0)?, row.get(1)?, row.get(2)?))
        })?;
        let mut results = Vec::new();
        for r in rows {
            results.push(r?);
        }
        Ok(results)
    }

    pub fn get_recent_executions(&self, _limit: usize) -> Result<Vec<(String, String, String)>> {
        // Mock data or stub if table doesn't exist
        Ok(vec![])
    }

    pub fn get_recent_deltas(&self, _limit: usize) -> Result<Vec<(String, String, String)>> {
        // Mock data or stub if table doesn't exist
        Ok(vec![])
    }

    // --- Navigation Map Support ---

    pub fn add_pin(
        &self,
        alias: &str,
        path: &str,
        scope: &str,
        agent_id: Option<&str>,
    ) -> Result<()> {
        let conn = self.pool.get()?;
        conn.execute(
            "INSERT OR REPLACE INTO pins (alias, path, scope, agent_id) VALUES (?, ?, ?, ?)",
            params![alias, path, scope, agent_id],
        )?;
        Ok(())
    }

    pub fn get_pins(&self, agent_id: &str) -> Result<Vec<(String, String, String)>> {
        let conn = self.pool.get()?;
        let mut stmt = conn.prepare(
            "SELECT alias, path, scope FROM pins WHERE scope = 'shared' OR agent_id = ?",
        )?;
        let rows = stmt.query_map(params![agent_id], |row| {
            Ok((row.get(0)?, row.get(1)?, row.get(2)?))
        })?;

        let mut results = Vec::new();
        for row in rows {
            results.push(row?);
        }
        Ok(results)
    }

    pub fn resolve_pin(&self, alias: &str, agent_id: &str) -> Result<Option<String>> {
        let conn = self.pool.get()?;
        let mut stmt = conn.prepare(
            "SELECT path FROM pins WHERE alias = ? AND (scope = 'shared' OR agent_id = ?)",
        )?;
        let res = stmt
            .query_row(params![alias, agent_id], |row| row.get(0))
            .optional()?;
        Ok(res)
    }

    pub fn log_navigation(&self, agent_id: &str, path: &str) -> Result<()> {
        let conn = self.pool.get()?;
        conn.execute(
            "INSERT INTO navigation_history (agent_id, path) VALUES (?, ?)",
            params![agent_id, path],
        )?;
        Ok(())
    }

    pub fn get_navigation_history(
        &self,
        agent_id: &str,
        limit: usize,
    ) -> Result<Vec<(String, String)>> {
        let conn = self.pool.get()?;
        let mut stmt = conn.prepare(
            "SELECT path, timestamp FROM navigation_history WHERE agent_id = ? ORDER BY timestamp DESC LIMIT ?"
        )?;
        let rows = stmt.query_map(params![agent_id, limit as i64], |row| {
            Ok((row.get(0)?, row.get(1)?))
        })?;

        let mut results = Vec::new();
        for row in rows {
            results.push(row?);
        }
        Ok(results)
    }
}
