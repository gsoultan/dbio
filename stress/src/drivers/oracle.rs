//! Oracle Database.

use crate::lab::{CONNECT, Ctx, Done, Driver, IO, Verdict};
use crate::rng::text;
use dbio_oracle::{Config, Conn, Error};

pub struct It;

impl Driver for It {
    plumbing!(dbio_oracle);
}

fn config(port: u16) -> Config {
    let mut c: Config = "oracle://dbio:dbio@127.0.0.1/FREEPDB1".parse().expect("a config");
    c.host("127.0.0.1", port).connect_timeout(CONNECT).io_timeout(Some(IO)).statement_cache_capacity(super::cache());
    c
}

fn verdict(e: &Error) -> Verdict {
    match e {
        Error::Io(_) | Error::Closed => Verdict::Net,
        Error::Db(d) => match d.code {
            // Starting, stopping, not open, or the listener has no service.
            1033 | 1034 | 1089 | 1090 | 1092 | 1109 | 3113 | 3114 | 3135 | 12514 | 12516 | 12518 | 12519 | 12520
            | 12521 | 12526 | 12528 | 12537 | 12541 | 12547 | 12564 | 12757 | 27101 | 28 | 18 | 20 | 1012 | 603 => {
                Verdict::Down
            }
            // Deadlock, busy, the table's definition changed, a column
            // dropped for the one that takes its name a moment later.
            904 | 60 | 54 | 8176 | 1410 | 8103 | 14411 | 1466 | 1555 => Verdict::Fine,
            _ => Verdict::Bad,
        },
        _ => Verdict::Bad,
    }
}

fn setup(c: &mut Conn) -> Result<(), Error> {
    for t in ["st_ledger", "st_churn", "st_many"] {
        c.execute(&format!("DROP TABLE IF EXISTS {t} PURGE"), &())?;
    }
    for sql in [
        "CREATE TABLE st_ledger (w NUMBER(9), seq NUMBER(18), body CLOB, PRIMARY KEY (w, seq))",
        "CREATE TABLE st_many (w NUMBER(9), n NUMBER(9), s VARCHAR2(50))",
        "CREATE TABLE st_churn (id NUMBER(9) PRIMARY KEY, v VARCHAR2(40), note CLOB, b BLOB, pad VARCHAR2(3000))",
        "INSERT INTO st_churn SELECT level - 1, TO_CHAR((level - 1) * 3), 'n' || (level - 1), HEXTORAW('00FF'), RPAD('p', 500, 'p') FROM dual CONNECT BY level <= 100",
    ] {
        c.execute(sql, &())?;
    }
    Ok(())
}

fn churn(c: &mut Conn, x: &mut Ctx) -> Result<(), Error> {
    // The change of a column below, cut short before its last step.
    let v: i64 = c.query_scalar(
        "SELECT COUNT(*) FROM user_tab_columns WHERE table_name = 'ST_CHURN' AND column_name = 'V'",
        &(),
    )?;
    if v == 0 {
        return c.execute("ALTER TABLE st_churn RENAME COLUMN v2 TO v", &()).map(drop);
    }
    let has: i64 = c.query_scalar(
        "SELECT COUNT(*) FROM user_tab_columns WHERE table_name = 'ST_CHURN' AND column_name = 'EXTRA'",
        &(),
    )?;
    let ty = ["NUMBER", "CLOB", "VARCHAR2(20)", "BLOB", "DATE", "RAW(20)", "BINARY_DOUBLE"][x.rng.below(7) as usize];
    let sql = match x.rng.below(10) {
        0..=3 if has == 0 => format!("ALTER TABLE st_churn ADD extra {ty}"),
        0..=3 => "ALTER TABLE st_churn DROP COLUMN extra".into(),
        4 => "BEGIN DBMS_STATS.GATHER_TABLE_STATS(USER, 'ST_CHURN', no_invalidate => FALSE); END;".into(),
        5 => format!("ALTER TABLE st_churn MODIFY v VARCHAR2({})", 40 + x.rng.below(400)),
        6 => "GRANT SELECT ON st_churn TO PUBLIC".into(),
        7 => {
            let to = if x.rng.below(2) == 0 { "VARCHAR2(40)" } else { "CLOB" };
            // A column that changes between text and a LOB.
            for sql in [
                "ALTER TABLE st_churn ADD v2 VARCHAR2(40)".replace("VARCHAR2(40)", to),
                "UPDATE st_churn SET v2 = v".into(),
                "ALTER TABLE st_churn DROP COLUMN v".into(),
            ] {
                match c.execute(&sql, &()) {
                    Err(Error::Db(e)) if e.code == 1430 => {}
                    r => drop(r?),
                }
            }
            "ALTER TABLE st_churn RENAME COLUMN v2 TO v".into()
        }
        8 => "ALTER TABLE st_churn MOVE ONLINE".into(),
        _ => "DELETE FROM st_many".into(),
    };
    match c.execute(&sql, &()) {
        // A width it cannot shrink to, or a CLOB that takes none; a column
        // left by a change cut short.
        Err(Error::Db(e)) if [1441, 22859, 22858, 1430].contains(&e.code) => Ok(()),
        r => r.map(drop),
    }
}

const ONE: &str = "SELECT :1 FROM dual";
const ECHO_MAX: usize = 4000;
const BODY_MAX: usize = 30_000;
const ECHO: &str = "SELECT :1, :2 FROM dual";
const ROWS: &str = "SELECT level, 'r' || level FROM dual CONNECT BY level <= :1";
const INSERT: &str = "INSERT INTO st_ledger VALUES (:1, :2, :3)";
const COUNT: &str = "SELECT COUNT(*) FROM st_ledger WHERE w = :1 AND seq >= :2";
const LEDGER: &str = "SELECT MAX(seq), SUM(CASE WHEN seq < 0 THEN 1 ELSE 0 END) FROM st_ledger WHERE w = :1";
const TRIM: &str = "DELETE FROM st_ledger WHERE w = :1 AND seq < :2";
fn many(k: i64) -> String {
    format!("SELECT :1 * {k} /* {k} */ FROM dual")
}

macro_rules! ops {
    ($($kw:ident)?; $aw:ident; $m:path) => {
        use super::*;
        use $m as api;
        use crate::{same, wrong};
        use api::Conn;

        sql_ops!($($kw)?; $aw);

        pub $($kw)? fn op(c: &mut Conn, x: &mut Ctx) -> Done<Error> {
            let w = x.worker as i32;
            match x.rng.below(20) {
                0 => {
                    x.op = "refused";
                    let r = match x.rng.below(4) {
                        0 => $aw!(c.execute("SELEC 1", &())),
                        1 => $aw!(c.execute("SELECT * FROM st_nowhere WHERE id = :1", &(1,))),
                        2 => $aw!(c.execute("INSERT INTO st_churn (id) VALUES (1)", &())),
                        _ => $aw!(c.execute("INSERT INTO st_churn (id) VALUES (:1)", &(2,))),
                    };
                    match r {
                        Err(Error::Db(e)) if [900, 942, 1].contains(&e.code) => {}
                        Ok(_) => wrong!("a bad statement succeeded"),
                        Err(e) => return Err(e.into()),
                    }
                }
                1..=5 => {
                    x.op = "churned";
                    let id = x.rng.below(100) as i32;
                    let sql = ["SELECT * FROM st_churn WHERE id = :1", "SELECT id, note, v FROM st_churn WHERE id = :1",
                        "SELECT v, id, 'n' || id AS note FROM st_churn WHERE id = :1"][x.rng.below(3) as usize];
                    let mut rows = $aw!(c.query(sql, &(id,)))?;
                    let Some(r) = $aw!(rows.next())? else { wrong!("no row {id}") };
                    same!(r.get::<i32, _>("ID")?, id, "id");
                    same!(r.get::<String, _>("NOTE")?, format!("n{id}"), "note");
                    let v = r.get::<String, _>("V").or_else(|_| r.get("V2"));
                    same!(v?, (id * 3).to_string(), "v");
                    if $aw!(rows.next())?.is_some() {
                        wrong!("two rows {id}");
                    }
                }
                6 => {
                    x.op = "churned rows";
                    let mut rows = $aw!(c.query("SELECT id, v, b, note FROM st_churn ORDER BY id", &()))?;
                    let mut i = 0;
                    while let Some(r) = $aw!(rows.next())? {
                        same!(r.get::<i32, _>(0)?, i, "id");
                        same!(r.get::<String, _>(1)?, (i * 3).to_string(), "v");
                        same!(r.get::<Vec<u8>, _>(2)?, [0u8, 255], "b");
                        same!(r.get::<String, _>(3)?, format!("n{i}"), "note");
                        i += 1;
                    }
                    same!(i, 100, "rows");
                }
                7 => {
                    x.op = "array";
                    let n = 1 + x.rng.below(500) as i32;
                    let rows: Vec<(i32, i32, String)> = (0..n).map(|i| (w, i, format!("s{i}"))).collect();
                    same!($aw!(c.execute_many("INSERT INTO st_many VALUES (:1, :2, :3)", &rows))?, n as u64, "array rows");
                }
                _ => $aw!(common(c, x))?,
            }
            Ok(())
        }
    };
}

mod b {
    ops!(; now; dbio_oracle);
}
mod k {
    ops!(async; later; dbio_oracle::kinetio);
}
