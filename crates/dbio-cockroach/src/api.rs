//! The retry loop and the read in the past, written once for both front
//! ends. Each macro takes the macro that finishes a call: [`now!`] for the
//! blocking API, whose calls return at once, [`awaiting!`] for kinetio's,
//! and the one that sleeps.

/// A blocking call: already done.
macro_rules! now {
    ($e:expr) => {
        $e
    };
}

/// Awaits a call.
#[cfg(feature = "kinetio")]
macro_rules! awaiting {
    ($e:expr) => {
        $e.await
    };
}

/// The body of `execute_tx`: `$conn` a connection, `$opts` its transaction's
/// options, `$f` the function, `$retrier` the bound.
macro_rules! execute_tx_body {
    ($conn:expr, $opts:expr, $retrier:expr, $f:ident, $aw:ident, $sleep:ident) => {{
        let mut tx = $aw!($conn.transaction_with($opts)).map_err(|e| TxError::Failed(E::from(e)))?;
        $aw!(tx.batch_execute(SAVEPOINT)).map_err(|e| TxError::Failed(E::from(e)))?;
        let mut retries = 0u32;
        loop {
            let err = match $aw!($f(&mut tx)) {
                Ok(v) => match $aw!(tx.batch_execute(RELEASE)) {
                    // Committed; this only settles the transaction's bookkeeping.
                    Ok(()) => return $aw!(tx.commit()).map(|()| v).map_err(|e| TxError::Failed(E::from(e))),
                    Err(e) => release_failed::<E>(e)?,
                },
                Err(e) => e,
            };
            // Anything else ends it here; dropping `tx` rolls it back.
            if !is_retryable(&err) {
                return Err(TxError::Failed(err));
            }
            if retries >= $retrier.max_retries {
                return Err(TxError::RetryLimit { retries, last: err });
            }
            $aw!(tx.batch_execute(ROLLBACK_TO)).map_err(|e| TxError::Failed(E::from(e)))?;
            if let Some(d) = backoff(retries) {
                $sleep!(d);
            }
            retries += 1;
        }
    }};
}

/// The body of `read_as_of`.
macro_rules! read_as_of_body {
    ($conn:expr, $at:expr, $f:ident, $aw:ident) => {{
        let opts = TxOptions { read_only: true, ..TxOptions::default() };
        let mut tx = $aw!($conn.transaction_with(opts))?;
        $aw!(tx.batch_execute(StackStr::set_transaction($at).as_str()))?;
        let v = $aw!($f(&mut tx))?;
        $aw!(tx.commit())?;
        Ok(v)
    }};
}
