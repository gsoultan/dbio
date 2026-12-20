//! Always Encrypted: a column master key held by the client, a column
//! encryption key the server keeps wrapped by it, and columns the server
//! only ever sees as ciphertext. Skipped unless MSSQL_URL is set.
#![cfg(feature = "always-encrypted")]

use dbio_mssql::ae::RsaKeyStore;
use dbio_mssql::{Config, Conn, Date, DateTime, DateTimeOffset, Decimal, Guid, Time, ToSql, Typed};
use std::sync::{Arc, Mutex};

const PATH: &str = "test/key1";
const PEM: &str = include_str!("data/ae_cmk.pem");
const TABLE: &str = "dbio_ae_t";

fn url() -> Option<String> {
    std::env::var("MSSQL_URL").ok().filter(|u| !u.is_empty())
}

fn store() -> RsaKeyStore {
    let mut s = RsaKeyStore::new();
    s.add_pem(PATH, PEM).unwrap();
    s
}

fn hex(b: &[u8]) -> String {
    b.iter().map(|x| format!("{x:02X}")).collect()
}

static SETUP: Mutex<bool> = Mutex::new(false);

/// Creates the keys and the table once, on a plain connection.
fn setup(url: &str) {
    let mut done = SETUP.lock().unwrap();
    if *done {
        return;
    }
    let mut c = Conn::connect(url).unwrap();
    let cek: Vec<u8> = (0..32u8).map(|i| i.wrapping_mul(37).wrapping_add(11)).collect();
    let wrapped = store().encrypt_column_encryption_key(PATH, &cek).unwrap();
    c.execute(&format!(
        "IF OBJECT_ID('{TABLE}') IS NOT NULL DROP TABLE {TABLE};
         IF EXISTS (SELECT 1 FROM sys.column_encryption_keys WHERE name = 'dbio_cek') DROP COLUMN ENCRYPTION KEY dbio_cek;
         IF EXISTS (SELECT 1 FROM sys.column_master_keys WHERE name = 'dbio_cmk') DROP COLUMN MASTER KEY dbio_cmk;"
    ), &())
    .unwrap();
    c.execute(
        &format!("CREATE COLUMN MASTER KEY dbio_cmk WITH (KEY_STORE_PROVIDER_NAME = 'DBIO_KEYS', KEY_PATH = '{PATH}')"),
        &(),
    )
    .unwrap();
    c.execute(
        &format!(
            "CREATE COLUMN ENCRYPTION KEY dbio_cek WITH VALUES (COLUMN_MASTER_KEY = dbio_cmk, \
         ALGORITHM = 'RSA_OAEP', ENCRYPTED_VALUE = 0x{})",
            hex(&wrapped)
        ),
        &(),
    )
    .unwrap();
    let det = "ENCRYPTED WITH (COLUMN_ENCRYPTION_KEY = dbio_cek, ENCRYPTION_TYPE = DETERMINISTIC, \
               ALGORITHM = 'AEAD_AES_256_CBC_HMAC_SHA_256')";
    let rnd = "ENCRYPTED WITH (COLUMN_ENCRYPTION_KEY = dbio_cek, ENCRYPTION_TYPE = RANDOMIZED, \
               ALGORITHM = 'AEAD_AES_256_CBC_HMAC_SHA_256')";
    c.execute(
        &format!(
            "CREATE TABLE {TABLE} (
           id int PRIMARY KEY,
           code nvarchar(50) COLLATE Latin1_General_BIN2 {det},
           num int {det},
           big bigint {rnd},
           note nvarchar(max) {rnd},
           amount decimal(10,2) {rnd},
           at datetime2(3) {rnd},
           blob varbinary(100) {rnd},
           flag bit {rnd},
           ratio float {rnd},
           day date {rnd},
           tod time(3) {rnd},
           dto datetimeoffset(7) {rnd},
           cash money {rnd},
           g uniqueidentifier {rnd},
           ascii varchar(30) COLLATE Latin1_General_BIN2 {det},
           plain nvarchar(20) NULL
         )"
        ),
        &(),
    )
    .unwrap();
    *done = true;
}

fn ae_conn(url: &str) -> Conn {
    let mut config: Config = url.parse().unwrap();
    config.key_store_provider("DBIO_KEYS", Arc::new(store()));
    Conn::connect_config(&config).unwrap()
}

#[test]
fn round_trip_and_deterministic_lookup() {
    let Some(url) = url() else { return };
    setup(&url);
    let mut c = ae_conn(&url);
    c.execute(&format!("DELETE FROM {TABLE}"), &()).unwrap();

    let date = Date { year: 2024, month: 2, day: 29 };
    let time = Time { hour: 13, minute: 14, second: 15, nanos: 123_000_000 };
    let dt = DateTime { date, time };
    let dto = DateTimeOffset {
        local: DateTime { date, time: Time { hour: 1, minute: 2, second: 3, nanos: 456_789_100 } },
        offset_minutes: -330,
    };
    let guid: Guid = "6F9619FF-8B86-D011-B42D-00C04FC964FF".parse().unwrap();
    let amount: Decimal = "-1234.56".parse().unwrap();
    let cash: Decimal = "12.3400".parse().unwrap();
    let note = "secret ü ".repeat(1000);
    // A varchar column takes text only in its own collation.
    let bin2 = {
        let rows = c.query(&format!("SELECT TOP 0 ascii FROM {TABLE}"), &()).unwrap();
        let col = rows.columns().first().unwrap().type_info().collation();
        drop(rows);
        col
    };
    for id in 1..=3i32 {
        let code = format!("C-{id}");
        let blob = vec![id as u8; 40];
        let params: [&(dyn ToSql + Sync); 17] = [
            &id,
            &Typed::new(code.as_str(), "nvarchar(50)"),
            &(id * 100),
            &(-1i64 << 40),
            &Typed::new(note.as_str(), "nvarchar(max)"),
            &Typed::new(&amount, "decimal(10,2)"),
            &Typed::new(&dt, "datetime2(3)"),
            &Typed::new(blob.as_slice(), "varbinary(100)"),
            &(id % 2 == 0),
            &-2.25f64,
            &date,
            &Typed::new(&time, "time(3)"),
            &dto,
            &Typed::new(&cash, "money"),
            &guid,
            &Typed::new("ascii text", "varchar(30)").collation(bin2),
            &"visible",
        ];
        c.execute(
            &format!(
                "INSERT INTO {TABLE} (id,code,num,big,note,amount,at,blob,flag,ratio,day,tod,dto,cash,g,ascii,plain) \
                 VALUES (@p1,@p2,@p3,@p4,@p5,@p6,@p7,@p8,@p9,@p10,@p11,@p12,@p13,@p14,@p15,@p16,@p17)"
            ),
            &params[..],
        )
        .unwrap();
    }

    // A deterministic column can be compared; the driver encrypts the
    // parameter as the server describes it.
    let mut rows = 0;
    c.for_each(
        &format!("SELECT id,code,num,big,note,amount,at,blob,flag,ratio,day,tod,dto,cash,g,ascii,plain FROM {TABLE} WHERE code = @p1"),
        &(Typed::new("C-2", "nvarchar(50)"),),
        |r| {
            rows += 1;
            assert_eq!(r.get::<i32, _>(0)?, 2);
            assert_eq!(r.get::<&str, _>(1)?, "C-2");
            assert_eq!(r.get::<i32, _>(2)?, 200);
            assert_eq!(r.get::<i64, _>(3)?, -1i64 << 40);
            assert_eq!(r.get::<&str, _>(4)?, note);
            assert_eq!(r.get::<Decimal, _>(5)?, amount);
            assert_eq!(r.get::<DateTime, _>(6)?, dt);
            assert_eq!(r.get::<&[u8], _>(7)?, &[2u8; 40][..]);
            assert!(r.get::<bool, _>(8)?);
            assert_eq!(r.get::<f64, _>(9)?, -2.25);
            assert_eq!(r.get::<Date, _>(10)?, date);
            assert_eq!(r.get::<Time, _>(11)?, time);
            assert_eq!(r.get::<DateTimeOffset, _>(12)?, dto);
            assert_eq!(r.get::<Decimal, _>(13)?.to_f64(), 12.34);
            assert_eq!(r.get::<Guid, _>(14)?, guid);
            assert_eq!(r.get::<&str, _>(15)?, "ascii text");
            assert_eq!(r.get::<&str, _>(16)?, "visible");
            Ok(())
        },
    )
    .unwrap();
    assert_eq!(rows, 1);
    let n: i32 = c.query_scalar(&format!("SELECT COUNT(*) FROM {TABLE} WHERE num = @p1"), &(300i32,)).unwrap();
    assert_eq!(n, 1);
    // The same statement again takes the cached plan.
    let n: i32 = c.query_scalar(&format!("SELECT COUNT(*) FROM {TABLE} WHERE num = @p1"), &(100i32,)).unwrap();
    assert_eq!(n, 1);
    let n: i32 = c
        .query_scalar(
            &format!("SELECT COUNT(*) FROM {TABLE} WHERE ascii = @p1"),
            &(Typed::new("ascii text", "varchar(30)").collation(bin2),),
        )
        .unwrap();
    assert_eq!(n, 3);
    // NULL in an encrypted column.
    c.execute(
        &format!("UPDATE {TABLE} SET note = @p1 WHERE id = @p2"),
        &(Typed::new(&None::<&str>, "nvarchar(max)"), 3i32),
    )
    .unwrap();
    let v: Option<String> = c.query_scalar(&format!("SELECT note FROM {TABLE} WHERE id = @p1"), &(3i32,)).unwrap();
    assert_eq!(v, None);

    // Without the key the server hands out ciphertext only.
    let mut plain = Conn::connect(&url).unwrap();
    let raw: Vec<u8> = plain.query_scalar(&format!("SELECT code FROM {TABLE} WHERE id = @p1"), &(1i32,)).unwrap();
    assert_eq!(raw.first(), Some(&1u8));
    assert_eq!(raw.len(), 1 + 32 + 16 + 16);
    // And a plain parameter is refused for an encrypted column.
    assert!(
        plain.query_scalar::<i32, _>(&format!("SELECT COUNT(*) FROM {TABLE} WHERE code = @p1"), &("C-1",)).is_err()
    );
}

#[test]
fn wrong_key_is_an_error_not_garbage() {
    let Some(url) = url() else { return };
    setup(&url);
    let mut c = ae_conn(&url);
    c.execute(
        &format!(
            "IF NOT EXISTS (SELECT 1 FROM {TABLE} WHERE id = 99) INSERT INTO {TABLE} (id, plain) VALUES (99, 'x')"
        ),
        &(),
    )
    .unwrap();
    // A provider with another key fails to unwrap the column key.
    let mut other = RsaKeyStore::new();
    other.add_pem(PATH, include_str!("data/ae_other.pem")).unwrap();
    let mut config: Config = url.parse().unwrap();
    config.key_store_provider("DBIO_KEYS", Arc::new(other));
    let mut bad = Conn::connect_config(&config).unwrap();
    let e = bad.query_scalar::<i32, _>(&format!("SELECT num FROM {TABLE} WHERE id = @p1"), &(1i32,));
    assert!(e.is_err(), "{e:?}");
    // The connection is still usable.
    let n: i32 = bad.query_scalar("SELECT 1", &()).unwrap();
    assert_eq!(n, 1);
}

#[cfg(feature = "kinetio")]
#[test]
fn on_kinetio() {
    let Some(url) = url() else { return };
    setup(&url);
    let mut config: Config = url.parse().unwrap();
    config.key_store_provider("DBIO_KEYS", Arc::new(store()));
    kinetio::block_on(async move {
        let mut c = dbio_mssql::kinetio::Conn::connect_config(&config).await.unwrap();
        c.execute(&format!("DELETE FROM {TABLE} WHERE id = 50"), &()).await.unwrap();
        c.execute(
            &format!("INSERT INTO {TABLE} (id, code, num) VALUES (@p1, @p2, @p3)"),
            &(50i32, Typed::new("K-50", "nvarchar(50)"), 5000i32),
        )
        .await
        .unwrap();
        let n: i32 = c
            .query_scalar(&format!("SELECT num FROM {TABLE} WHERE code = @p1"), &(Typed::new("K-50", "nvarchar(50)"),))
            .await
            .unwrap();
        assert_eq!(n, 5000);
    });
}
