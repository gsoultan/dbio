//! The operations every SQL driver runs alike, from the SQL each module
//! gives as constants: `ONE`, `ECHO`, `ROWS`, `INSERT`, `COUNT`, `LEDGER`,
//! `TRIM` and `many(k)`.

macro_rules! sql_ops {
    ($($kw:ident)?; $aw:ident) => {
        pub $($kw)? fn check(c: &mut Conn, nonce: i64) -> Done<Error> {
            let v: i64 = $aw!(c.query_scalar(ONE, &(nonce,)))?;
            same!(v, nonce, "the server's answer");
            Ok(())
        }

        $($kw)? fn common(c: &mut Conn, x: &mut Ctx) -> Done<Error> {
            let w = x.worker as i32;
            let seed = x.rng.next();
            match x.rng.below(12) {
                0 => {
                    x.op = "echo";
                    let s = text(seed, x.rng.len(ECHO_MAX));
                    let n = seed as i64 >> 4;
                    let (a, b): (i64, Option<String>) = $aw!(c.query_one(ECHO, &(n, s.as_str())))?;
                    same!(a, n, "number");
                    same!(b.unwrap_or_default(), s, "text of {}", s.len());
                }
                1 | 2 => {
                    x.op = "rows";
                    let n = 1 + x.rng.below(3000) as i32;
                    let mut rows = $aw!(c.query(ROWS, &(n,)))?;
                    let mut i = 0;
                    while let Some(r) = $aw!(rows.next())? {
                        i += 1;
                        let g = r.get::<i64, _>(0)?;
                        same!(r.get::<&str, _>(1)?, format!("r{g}"), "row text");
                    }
                    same!(i, n, "rows");
                }
                3 => {
                    x.op = "rows left";
                    let n = [5, 500, 60_000][x.rng.below(3) as usize];
                    let mut rows = $aw!(c.query(ROWS, &(n,)))?;
                    for _ in 0..x.rng.below(20) {
                        let Some(r) = $aw!(rows.next())? else { break };
                        same!(r.get::<&str, _>(1)?, format!("r{}", r.get::<i64, _>(0)?), "row");
                    }
                }
                4 | 5 => {
                    x.op = "write";
                    x.tried += 1;
                    let seq = x.tried;
                    let body = text(seq as u64, x.rng.len(BODY_MAX));
                    let n = $aw!(c.execute(INSERT, &(w, seq, body.as_str())))?;
                    x.acked = seq;
                    same!(n, 1, "inserted");
                }
                6 => {
                    x.op = "transaction";
                    let mut tx = $aw!(c.transaction())?;
                    let n = 1 + x.rng.below(5) as i64;
                    let first = x.tried + 1;
                    x.tried += n;
                    for seq in first..first + n {
                        $aw!(tx.execute(INSERT, &(w, seq, "tx")))?;
                    }
                    if x.rng.below(3) == 0 {
                        let mut sp = $aw!(tx.savepoint())?;
                        $aw!(sp.execute(INSERT, &(w, -1i64, "never")))?;
                        if x.rng.below(2) == 0 {
                            $aw!(sp.rollback())?;
                        }
                    }
                    let got: i64 = $aw!(tx.query_scalar(COUNT, &(w, first)))?;
                    same!(got, n, "rows in the transaction");
                    $aw!(tx.commit())?;
                    x.acked = first + n - 1;
                }
                7 => {
                    x.op = "rollback";
                    let mut tx = $aw!(c.transaction())?;
                    $aw!(tx.execute(INSERT, &(w, -2i64, "never")))?;
                    if x.rng.below(2) == 0 {
                        $aw!(tx.rollback())?;
                    }
                }
                8 | 9 => {
                    x.op = "ledger";
                    let (tried, acked) = (x.tried, x.acked);
                    let (max, never): (Option<i64>, Option<i64>) = $aw!(c.query_one(LEDGER, &(w,)))?;
                    same!(never.unwrap_or(0), 0, "rolled back rows");
                    let max = max.unwrap_or(0);
                    if max < acked || max > tried {
                        wrong!("the ledger ends at {max}, acknowledged {acked}, tried {tried}");
                    }
                    $aw!(c.execute(TRIM, &(w, max - 20)))?;
                }
                _ => {
                    x.op = "many statements";
                    let k = x.rng.below(300) as i64;
                    let v: i64 = $aw!(c.query_scalar(&many(k), &(3i64,)))?;
                    same!(v, 3 * k, "statement {k}");
                }
            }
            Ok(())
        }
    };
}
