//! Once warm, a retried transaction and a read in the past allocate
//! nothing. Counted with a global allocator; skipped unless COCKROACH_URL is
//! set.

use dbio_cockroach::{AsOf, Conn, Error, TxOptions, execute_tx, read_as_of};
use std::alloc::{GlobalAlloc, Layout, System};
use std::sync::atomic::{AtomicBool, AtomicU64, Ordering};
use std::time::{Duration, SystemTime};

struct Counting;
static ALLOCS: AtomicU64 = AtomicU64::new(0);
static ON: AtomicBool = AtomicBool::new(false);

unsafe impl GlobalAlloc for Counting {
    unsafe fn alloc(&self, l: Layout) -> *mut u8 {
        if ON.load(Ordering::Relaxed) {
            ALLOCS.fetch_add(1, Ordering::Relaxed);
        }
        unsafe { System.alloc(l) }
    }
    unsafe fn dealloc(&self, p: *mut u8, l: Layout) {
        unsafe { System.dealloc(p, l) }
    }
    unsafe fn realloc(&self, p: *mut u8, l: Layout, n: usize) -> *mut u8 {
        if ON.load(Ordering::Relaxed) {
            ALLOCS.fetch_add(1, Ordering::Relaxed);
        }
        unsafe { System.realloc(p, l, n) }
    }
}

#[global_allocator]
static A: Counting = Counting;

fn allocs(mut f: impl FnMut(i64)) -> u64 {
    for i in 0..10 {
        f(i);
    }
    ALLOCS.store(0, Ordering::SeqCst);
    ON.store(true, Ordering::SeqCst);
    for i in 0..50 {
        f(i);
    }
    ON.store(false, Ordering::SeqCst);
    ALLOCS.load(Ordering::SeqCst)
}

// One test, so the counter sees one thread only.
#[test]
fn steady_state_allocates_nothing() {
    let Some(url) = std::env::var("COCKROACH_URL").ok().filter(|u| !u.is_empty()) else { return };
    let mut c = Conn::connect(&url).unwrap();
    let t = format!("alloc_{}", std::process::id());
    c.batch_execute(&format!("DROP TABLE IF EXISTS {t}; CREATE TABLE {t} (k INT8 PRIMARY KEY, v INT8)")).unwrap();
    c.batch_execute(&format!("INSERT INTO {t} SELECT g, 0 FROM generate_series(0, 99) g")).unwrap();
    let read = format!("SELECT v FROM {t} WHERE k = $1");
    let write = format!("UPDATE {t} SET v = $1 WHERE k = $2");

    let n = allocs(|i| {
        execute_tx(&mut c, TxOptions::default(), |tx| {
            let v: i64 = tx.query_scalar(read.as_str(), &(i,))?;
            tx.execute(write.as_str(), &(v + 1, i))?;
            Ok::<_, Error>(())
        })
        .unwrap();
    });
    assert_eq!(n, 0, "a retried transaction");

    std::thread::sleep(Duration::from_millis(10));
    let then = SystemTime::now();
    let n = allocs(|i| {
        let _: i64 = read_as_of(&mut c, AsOf::At(then), |tx| tx.query_scalar(read.as_str(), &(i,))).unwrap();
    });
    assert_eq!(n, 0, "a read in the past");

    #[cfg(feature = "kinetio")]
    kinetio::block_on(async {
        let mut c = dbio_cockroach::kinetio::Conn::connect(&url).await.unwrap();
        for round in 0..2 {
            if round == 1 {
                ALLOCS.store(0, Ordering::SeqCst);
                ON.store(true, Ordering::SeqCst);
            }
            for i in 0..20i64 {
                dbio_cockroach::kinetio::execute_tx(&mut c, TxOptions::default(), async |tx| {
                    let v: i64 = tx.query_scalar(read.as_str(), &(i,)).await?;
                    tx.execute(write.as_str(), &(v + 1, i)).await?;
                    Ok::<_, Error>(())
                })
                .await
                .unwrap();
                let _: i64 = dbio_cockroach::kinetio::read_as_of(&mut c, AsOf::At(then), async |tx| {
                    tx.query_scalar(read.as_str(), &(i,)).await
                })
                .await
                .unwrap();
            }
        }
        ON.store(false, Ordering::SeqCst);
        assert_eq!(ALLOCS.load(Ordering::SeqCst), 0, "kinetio");
    });
}
