//! Once warm, statements on encrypted columns allocate nothing: the
//! parameters are described once, the keys unwrapped once, and the values
//! sealed and opened in the connection's buffers. Counted with a global
//! allocator; skipped unless MSSQL_URL is set.
#![cfg(feature = "always-encrypted")]

use dbio_mssql::ae::RsaKeyStore;
use dbio_mssql::{Config, Conn, Decimal, Typed};
use std::alloc::{GlobalAlloc, Layout, System};
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, AtomicU64, Ordering};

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

fn allocs(mut f: impl FnMut(i32)) -> u64 {
    for i in 0..10 {
        f(i);
    }
    ALLOCS.store(0, Ordering::SeqCst);
    ON.store(true, Ordering::SeqCst);
    for i in 10..110 {
        f(i);
    }
    ON.store(false, Ordering::SeqCst);
    ALLOCS.load(Ordering::SeqCst)
}

const PATH: &str = "test/alloc";

#[test]
fn encrypted_statements_allocate_nothing() {
    let Some(url) = std::env::var("MSSQL_URL").ok().filter(|u| !u.is_empty()) else { return };
    let mut store = RsaKeyStore::new();
    store.add_pem(PATH, include_str!("data/ae_cmk.pem")).unwrap();
    let cek: Vec<u8> = (0..32u8).map(|i| i ^ 0x5a).collect();
    let wrapped: String =
        store.encrypt_column_encryption_key(PATH, &cek).unwrap().iter().map(|b| format!("{b:02X}")).collect();
    let mut c = Conn::connect(&url).unwrap();
    let t = "dbio_ae_alloc";
    for sql in [
        format!("IF OBJECT_ID('{t}') IS NOT NULL DROP TABLE {t}"),
        "IF EXISTS (SELECT 1 FROM sys.column_encryption_keys WHERE name = 'dbio_cek_alloc') DROP COLUMN ENCRYPTION KEY dbio_cek_alloc".into(),
        "IF EXISTS (SELECT 1 FROM sys.column_master_keys WHERE name = 'dbio_cmk_alloc') DROP COLUMN MASTER KEY dbio_cmk_alloc".into(),
        format!("CREATE COLUMN MASTER KEY dbio_cmk_alloc WITH (KEY_STORE_PROVIDER_NAME = 'DBIO_KEYS', KEY_PATH = '{PATH}')"),
        format!(
            "CREATE COLUMN ENCRYPTION KEY dbio_cek_alloc WITH VALUES (COLUMN_MASTER_KEY = dbio_cmk_alloc, \
             ALGORITHM = 'RSA_OAEP', ENCRYPTED_VALUE = 0x{wrapped})"
        ),
        format!(
            "CREATE TABLE {t} (id int PRIMARY KEY, \
             code nvarchar(20) COLLATE Latin1_General_BIN2 ENCRYPTED WITH (COLUMN_ENCRYPTION_KEY = dbio_cek_alloc, \
               ENCRYPTION_TYPE = DETERMINISTIC, ALGORITHM = 'AEAD_AES_256_CBC_HMAC_SHA_256'), \
             amount decimal(10,2) ENCRYPTED WITH (COLUMN_ENCRYPTION_KEY = dbio_cek_alloc, \
               ENCRYPTION_TYPE = RANDOMIZED, ALGORITHM = 'AEAD_AES_256_CBC_HMAC_SHA_256'))"
        ),
    ] {
        c.execute(&sql, &()).unwrap();
    }

    let mut config: Config = url.parse().unwrap();
    config.key_store_provider("DBIO_KEYS", Arc::new(store));
    let mut c = Conn::connect_config(&config).unwrap();
    let insert = format!("INSERT INTO {t} (id, code, amount) VALUES (@p1, @p2, @p3)");
    let select = format!("SELECT id, code, amount FROM {t} WHERE code = @p1");
    let mut code = String::with_capacity(32);
    let n = allocs(|i| {
        use std::fmt::Write;
        code.clear();
        write!(code, "K-{i}").unwrap();
        let amount = Decimal::new(i128::from(i) * 101, 2);
        c.execute(&insert, &(i, Typed::new(code.as_str(), "nvarchar(20)"), Typed::new(&amount, "decimal(10,2)")))
            .unwrap();
        let mut seen = 0;
        c.for_each(&select, &(Typed::new(code.as_str(), "nvarchar(20)"),), |r| {
            assert_eq!(r.get::<i32, _>(0)?, i);
            assert_eq!(r.get::<&str, _>(1)?, code);
            assert_eq!(r.get::<Decimal, _>(2)?, amount);
            seen += 1;
            Ok(())
        })
        .unwrap();
        assert_eq!(seen, 1);
    });
    assert_eq!(n, 0, "allocations once warm");
}
