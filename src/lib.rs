//! Transactional actor-local effect ledger. External delivery can repeat.
use rusqlite::{params, Connection, OptionalExtension, TransactionBehavior};
use std::{path::Path, time::Duration};
#[derive(Debug)]
pub enum Error {
    Sql(rusqlite::Error),
    Conflict,
    IdReuse,
    Exhausted,
    InvalidId,
}
impl From<rusqlite::Error> for Error {
    fn from(x: rusqlite::Error) -> Self {
        Self::Sql(x)
    }
}
type Result<T> = std::result::Result<T, Error>;
#[derive(Debug, PartialEq, Eq)]
pub enum Receipt {
    Applied(i64),
    Duplicate(i64),
}
#[derive(Debug, PartialEq, Eq)]
pub struct Delivery {
    pub actor: String,
    pub message: String,
    pub payload: Vec<u8>,
}
pub struct Ledger {
    db: Connection,
}
impl Ledger {
    pub fn open(path: impl AsRef<Path>) -> Result<Self> {
        let db = Connection::open(path)?;
        db.busy_timeout(Duration::from_secs(5))?;
        let mode: String = db.query_row("PRAGMA journal_mode=WAL", [], |r| r.get(0))?;
        if !mode.eq_ignore_ascii_case("wal") {
            return Err(Error::Conflict);
        }
        db.execute_batch("PRAGMA synchronous=FULL;
          CREATE TABLE IF NOT EXISTS state(actor TEXT PRIMARY KEY, revision INTEGER NOT NULL, payload BLOB NOT NULL);
          CREATE TABLE IF NOT EXISTS inbox(actor TEXT NOT NULL, message TEXT NOT NULL, input BLOB NOT NULL, revision INTEGER NOT NULL, PRIMARY KEY(actor,message));
          CREATE TABLE IF NOT EXISTS outbox(actor TEXT NOT NULL, message TEXT NOT NULL, payload BLOB NOT NULL, delivered INTEGER NOT NULL DEFAULT 0, PRIMARY KEY(actor,message));")?;
        Ok(Self { db })
    }
    pub fn state(&self, actor: &str) -> Result<Option<(i64, Vec<u8>)>> {
        Ok(self
            .db
            .query_row(
                "SELECT revision,payload FROM state WHERE actor=?1",
                [actor],
                |r| Ok((r.get(0)?, r.get(1)?)),
            )
            .optional()?)
    }
    /// Expected revision guards the state read by a caller computing the effect.
    /// Duplicate inbound IDs return original receipt, not another state mutation.
    pub fn apply(
        &mut self,
        actor: &str,
        message: &str,
        input: &[u8],
        expected: i64,
        next_state: &[u8],
        outgoing: &[u8],
    ) -> Result<Receipt> {
        if actor.is_empty() || message.is_empty() || expected < 0 {
            return Err(Error::InvalidId);
        }
        let tx = self
            .db
            .transaction_with_behavior(TransactionBehavior::Immediate)?;
        let prior: Option<(Vec<u8>, i64)> = tx
            .query_row(
                "SELECT input,revision FROM inbox WHERE actor=?1 AND message=?2",
                params![actor, message],
                |r| Ok((r.get(0)?, r.get(1)?)),
            )
            .optional()?;
        if let Some((original, revision)) = prior {
            if original != input {
                return Err(Error::IdReuse);
            }
            return Ok(Receipt::Duplicate(revision));
        }
        let revision: i64 = tx
            .query_row("SELECT revision FROM state WHERE actor=?1", [actor], |r| {
                r.get(0)
            })
            .optional()?
            .unwrap_or(0);
        if revision != expected {
            return Err(Error::Conflict);
        }
        let next = revision.checked_add(1).ok_or(Error::Exhausted)?;
        tx.execute("INSERT INTO state(actor,revision,payload) VALUES(?1,?2,?3) ON CONFLICT(actor) DO UPDATE SET revision=excluded.revision,payload=excluded.payload", params![actor,next,next_state])?;
        tx.execute(
            "INSERT INTO inbox(actor,message,input,revision) VALUES(?1,?2,?3,?4)",
            params![actor, message, input, next],
        )?;
        tx.execute(
            "INSERT INTO outbox(actor,message,payload) VALUES(?1,?2,?3)",
            params![actor, message, outgoing],
        )?;
        tx.commit()?;
        Ok(Receipt::Applied(next))
    }
    pub fn pending(&self, limit: u32) -> Result<Vec<Delivery>> {
        let mut stmt = self.db.prepare("SELECT actor,message,payload FROM outbox WHERE delivered=0 ORDER BY actor,message LIMIT ?1")?;
        let rows = stmt.query_map([limit], |r| {
            Ok(Delivery {
                actor: r.get(0)?,
                message: r.get(1)?,
                payload: r.get(2)?,
            })
        })?;
        Ok(rows.collect::<std::result::Result<Vec<_>, _>>()?)
    }
    /// Acknowledge only after downstream confirmation. Unknown IDs fail closed.
    pub fn acknowledge(&mut self, actor: &str, message: &str) -> Result<()> {
        if self.db.execute(
            "UPDATE outbox SET delivered=1 WHERE actor=?1 AND message=?2",
            params![actor, message],
        )? != 1
        {
            return Err(Error::Conflict);
        }
        Ok(())
    }
}
#[cfg(test)]
mod tests {
    use super::*;
    #[test]
    fn crash_retry_and_dedupe() {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("ledger.db");
        let mut a = Ledger::open(&path).unwrap();
        assert_eq!(
            a.apply("x", "1", b"in", 0, b"state", b"send").unwrap(),
            Receipt::Applied(1)
        );
        drop(a);
        let mut b = Ledger::open(&path).unwrap();
        assert_eq!(
            b.apply("x", "1", b"in", 0, b"ignored", b"ignored").unwrap(),
            Receipt::Duplicate(1)
        );
        assert!(matches!(
            b.apply("x", "1", b"other", 1, b"x", b"x"),
            Err(Error::IdReuse)
        ));
        assert!(matches!(
            b.apply("x", "2", b"new", 0, b"x", b"x"),
            Err(Error::Conflict)
        ));
        assert_eq!(b.state("x").unwrap().unwrap(), (1, b"state".to_vec()));
        assert_eq!(b.pending(10).unwrap().len(), 1);
        b.acknowledge("x", "1").unwrap();
        b.acknowledge("x", "1").unwrap();
        assert!(b.pending(10).unwrap().is_empty());
    }
}
