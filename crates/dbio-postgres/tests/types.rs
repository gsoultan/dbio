//! The types beyond the basics, against a running server: each read typed,
//! sent back as a parameter, and read as `String`, which must be what the
//! server's own text output says. Skipped unless DATABASE_URL is set.

use dbio_postgres::Conn;
use dbio_postgres::types::{
    Array, Circle, Date, Inet, Interval, Line, LineSegment, MacAddr, MacAddr8, MultiArray, Multirange, Numeric, Path,
    PgBox, Point, Points, Polygon, Range, Time, TimeTz, Timestamp,
};
use std::net::IpAddr;
use std::ops::Bound;
use std::time::Duration;

fn conn() -> Option<Conn> {
    let u = std::env::var("DATABASE_URL").ok().filter(|u| !u.is_empty());
    if u.is_none() {
        eprintln!("DATABASE_URL not set; skipping");
    }
    u.map(|u| Conn::connect(&u).unwrap())
}

/// Every expression, read as `String`, equals the server's text output.
#[test]
fn text_matches_the_server() {
    let Some(mut c) = conn() else { return };
    c.batch_execute(
        "SET TimeZone = 'UTC'; SET IntervalStyle = 'postgres'; SET DateStyle = 'ISO, MDY'; SET extra_float_digits = 1",
    )
    .unwrap();
    for e in [
        "true",
        "12::int2",
        "-7::int4",
        "9000000000::int8",
        "4000000000::oid",
        "1.5::float4",
        "0.1::float4",
        "1e6::float4",
        "123456::float4",
        "3.14159265358979::float8",
        "1e15::float8",
        "1e14::float8",
        "0.0001::float8",
        "0.00001::float8",
        "-0::float8",
        "'NaN'::float8",
        "'-Infinity'::float8",
        "1.7976931348623157e308::float8",
        "5e-324::float8",
        "123.4500::numeric",
        "'\\x00ff10'::bytea",
        "'a0eebc99-9c0b-4ef8-bb6d-6bb9bd380a11'::uuid",
        "'{\"a\": [1, 2]}'::jsonb",
        "'2026-12-04'::date",
        "'0044-03-15 BC'::date",
        "'infinity'::date",
        "'2026-12-04 01:02:03.004005'::timestamp",
        "'2026-12-04 01:02:03'::timestamptz",
        "'1999-12-31 23:59:59.5'::timestamp",
        "'0001-01-01 00:00:00 BC'::timestamp",
        "'-infinity'::timestamptz",
        "'01:02:03.5'::time",
        "'24:00:00'::time",
        "'01:02:03+05:30'::timetz",
        "'01:02:03-08'::timetz",
        "'1 year 2 mons 3 days 04:05:06.7'::interval",
        "'-1 days +02:00'::interval",
        "'1 day -02:00'::interval",
        "'-1 year -2 mons'::interval",
        "'0'::interval",
        "'-00:00:00.000001'::interval",
        "'100 hours'::interval",
        "'192.168.1.5'::inet",
        "'192.168.1.0/24'::inet",
        "'192.168.1.0/24'::cidr",
        "'10.0.0.0/32'::cidr",
        "'::1'::inet",
        "'2001:db8::/32'::cidr",
        "'08:00:2b:01:02:03'::macaddr",
        "'08:00:2b:01:02:03:04:05'::macaddr8",
        "'(1.5,-2)'::point",
        "'{1,-1,0.5}'::line",
        "'[(0,0),(1,1)]'::lseg",
        "'(2,2),(0,0)'::box",
        "'[(0,0),(1,1),(2,0)]'::path",
        "'((0,0),(1,1),(2,0))'::path",
        "'((0,0),(1,1),(2,0))'::polygon",
        "'<(1,2),3>'::circle",
        "'[1,5)'::int4range",
        "'(,5]'::int8range",
        "'[1.5,)'::numrange",
        "'empty'::int4range",
        "'[2026-01-01,2026-02-01)'::daterange",
        "'[\"2026-01-01 00:00\",\"2026-01-02 00:00\")'::tsrange",
        "'[2026-01-01 00:00+00,)'::tstzrange",
        "'{[1,3), [5,7)}'::int4multirange",
        "'{}'::int4multirange",
        "'{[2026-01-01,2026-01-05)}'::datemultirange",
        "ARRAY[1, NULL, 3]",
        "ARRAY[[1, 2], [3, 4]]",
        "'[0:1]={5,6}'::int4[]",
        "ARRAY['a b', 'NULL', '', 'q\"x', 'back\\slash', '{}']",
        "ARRAY['2026-01-01 00:00:00'::timestamp]",
        "ARRAY['192.168.0.1'::inet, '10.0.0.0/8']",
        "ARRAY['(1,1),(0,0)'::box, '(2,2),(1,1)']",
        "ARRAY['[1,2)'::int4range, 'empty']",
        "ARRAY[1.5::numeric, 2]",
        "ARRAY['1 day'::interval]",
        "'{}'::int4[]",
        "ARRAY['{\"k\": 1}'::jsonb]",
    ] {
        let got: String = c.query_scalar(&format!("SELECT {e}"), &()).unwrap_or_else(|err| panic!("{e}: {err}"));
        // format's %s is the type's own output function, as the wire's text.
        let want: String = c.query_scalar(&format!("SELECT format('%s', {e})"), &()).unwrap();
        assert_eq!(got, want, "{e}");
    }
}

/// Each type read, then sent back as a parameter, comes back equal.
#[test]
fn typed_round_trips() {
    let Some(mut c) = conn() else { return };
    macro_rules! round {
        ($t:ty, $e:expr, $cast:expr) => {{
            let v: $t = c.query_scalar(&format!("SELECT {}", $e), &()).unwrap();
            let back: $t = c.query_scalar(&format!("SELECT $1::{}", $cast), &(v,)).unwrap();
            assert_eq!(back, v, "{}", $e);
            let same: bool = c.query_scalar(&format!("SELECT $1::{}::text = ({})::text", $cast, $e), &(v,)).unwrap();
            assert!(same, "{}", $e);
            v
        }};
    }
    assert_eq!(round!(Time, "'01:02:03.5'::time", "time"), Time::new(1, 2, 3, 500_000).unwrap());
    assert_eq!(round!(TimeTz, "'01:02:03+05:30'::timetz", "timetz").offset, 19_800);
    assert_eq!(
        round!(Interval, "'1 year 2 mons 3 days 04:05:06.7'::interval", "interval"),
        Interval { months: 14, days: 3, micros: 14_706_700_000 }
    );
    assert_eq!(round!(Duration, "'90 seconds'::interval", "interval"), Duration::from_secs(90));
    assert!(c.query_scalar::<Duration, _, _>("SELECT '1 day'::interval", &()).is_err());
    let i = round!(Inet, "'192.168.1.0/24'::inet", "inet");
    assert_eq!((i.addr.to_string(), i.prefix), ("192.168.1.0".into(), 24));
    round!(Inet, "'2001:db8::/32'::cidr", "cidr");
    assert_eq!(round!(IpAddr, "'::1'::inet", "inet"), "::1".parse::<IpAddr>().unwrap());
    assert!(c.query_scalar::<IpAddr, _, _>("SELECT '10.0.0.0/8'::inet", &()).is_err());
    // A cidr with host bits is refused before it is sent.
    let bad = Inet::new("10.0.0.1".parse().unwrap(), 8).unwrap();
    assert!(c.query_scalar::<bool, _, _>("SELECT $1::cidr IS NULL", &(bad,)).is_err());
    assert_eq!(round!(MacAddr, "'08:00:2b:01:02:03'::macaddr", "macaddr").to_string(), "08:00:2b:01:02:03");
    round!(MacAddr8, "'08:00:2b:01:02:03:04:05'::macaddr8", "macaddr8");
    let m8: String = c.query_scalar("SELECT $1::macaddr8::text", &(MacAddr([8, 0, 0x2b, 1, 2, 3]),)).unwrap();
    assert_eq!(m8, "08:00:2b:ff:fe:01:02:03");
    assert_eq!(round!(Point, "'(1.5,-2)'::point", "point"), Point { x: 1.5, y: -2.0 });
    round!(Line, "'{1,-1,0.5}'::line", "line");
    round!(LineSegment, "'[(0,0),(1,1)]'::lseg", "lseg");
    round!(PgBox, "'(2,2),(0,0)'::box", "box");
    round!(Circle, "'<(1,2),3>'::circle", "circle");
    // Paths and polygons: read in place, sent from a slice.
    let pts = [Point { x: 0.0, y: 0.0 }, Point { x: 1.0, y: 1.0 }, Point { x: 2.0, y: 0.0 }];
    let mut rows = c.query("SELECT '[(0,0),(1,1),(2,0)]'::path, '((0,0),(1,1),(2,0))'::polygon", &()).unwrap();
    let row = rows.next().unwrap().unwrap();
    let p: Points<'_> = row.get(0).unwrap();
    assert!(!p.closed());
    assert_eq!(p.collect::<Vec<_>>(), pts);
    let p: Points<'_> = row.get(1).unwrap();
    assert!(p.closed());
    assert_eq!(p.len(), 3);
    drop(rows);
    let same: bool = c
        .query_scalar("SELECT $1::path::text = '[(0,0),(1,1),(2,0)]'", &(Path { points: &pts, closed: false },))
        .unwrap();
    assert!(same);
    let t: String = c.query_scalar("SELECT $1::polygon::text", &(Polygon(&pts),)).unwrap();
    assert_eq!(t, "((0,0),(1,1),(2,0))");

    // Ranges.
    assert_eq!(
        round!(Range<i32>, "'[1,5)'::int4range", "int4range"),
        Range::new(Bound::Included(1), Bound::Excluded(5))
    );
    assert_eq!(round!(Range<i64>, "'(,5]'::int8range", "int8range").upper, Bound::Excluded(6));
    assert!(round!(Range<i32>, "'empty'::int4range", "int4range").empty);
    round!(Range<Date>, "'[2026-01-01,2026-02-01)'::daterange", "daterange");
    let r = round!(Range<Timestamp>, "'[2026-01-01 00:00+00,)'::tstzrange", "tstzrange");
    assert_eq!(r.upper, Bound::Unbounded);
    let n: Range<Numeric> = c.query_scalar("SELECT '[1.5,2.25]'::numrange", &()).unwrap();
    assert_eq!(n.lower, Bound::Included(Numeric("1.5".into())));
    let back: String = c.query_scalar("SELECT $1::numrange::text", &(n,)).unwrap();
    assert_eq!(back, "[1.5,2.25]");
    // Multiranges: read in place or into a Vec, sent from a slice.
    let mut rows = c.query("SELECT '{[1,3), [5,7)}'::int4multirange", &()).unwrap();
    let row = rows.next().unwrap().unwrap();
    let m: Multirange<'_, i32> = row.get(0).unwrap();
    assert_eq!(m.len(), 2);
    let v: Vec<Range<i32>> = m.collect::<Result<_, _>>().unwrap();
    drop(rows);
    assert_eq!(
        v,
        [Range::new(Bound::Included(1), Bound::Excluded(3)), Range::new(Bound::Included(5), Bound::Excluded(7))]
    );
    let back: Vec<Range<i32>> = c.query_scalar("SELECT $1::int4multirange", &(v.as_slice(),)).unwrap();
    assert_eq!(back, v);
    let t: String = c.query_scalar("SELECT $1::int4multirange::text", &(v,)).unwrap();
    assert_eq!(t, "{[1,3),[5,7)}");
    let ranges: Vec<Range<i32>> = c.query_scalar("SELECT ARRAY['[1,2)'::int4range, 'empty']", &()).unwrap();
    assert!(ranges[1].empty);

    // Arrays of the new types, and of several dimensions.
    let a: Vec<Inet> = c.query_scalar("SELECT ARRAY['192.168.0.1'::inet, '10.0.0.0/8']", &()).unwrap();
    let back: Vec<Inet> = c.query_scalar("SELECT $1::inet[]", &(a.as_slice(),)).unwrap();
    assert_eq!(back, a);
    let a: Vec<Interval> = c.query_scalar("SELECT ARRAY['1 day'::interval, '2 mons']", &()).unwrap();
    assert_eq!(a[1].months, 2);
    let a: Vec<Option<Timestamp>> = c.query_scalar("SELECT ARRAY[now(), NULL]", &()).unwrap();
    assert!(a[0].is_some() && a[1].is_none());
    let mut rows = c.query("SELECT ARRAY[[1, 2, 3], [4, NULL, 6]]", &()).unwrap();
    let row = rows.next().unwrap().unwrap();
    let arr: Array<'_, Option<i32>> = row.get(0).unwrap();
    assert_eq!(arr.ndim(), 2);
    assert_eq!(arr.dims().collect::<Vec<_>>(), [(2, 1), (3, 1)]);
    let elems: Vec<Option<i32>> = arr.collect::<Result<_, _>>().unwrap();
    drop(rows);
    assert_eq!(elems, [Some(1), Some(2), Some(3), Some(4), None, Some(6)]);
    let t: String =
        c.query_scalar("SELECT $1::int4[]::text", &(MultiArray { dims: &[2, 3], elems: elems.as_slice() },)).unwrap();
    assert_eq!(t, "{{1,2,3},{4,NULL,6}}");
    assert!(c.query_scalar::<Vec<i32>, _, _>("SELECT ARRAY[[1, 2], [3, 4]]", &()).is_err());
    let bad = MultiArray { dims: &[2, 2], elems: &[1i32, 2, 3][..] };
    assert!(c.query_scalar::<String, _, _>("SELECT $1::int4[]::text", &(bad,)).is_err());

    // A table of them, written and read back.
    c.batch_execute(
        "DROP TABLE IF EXISTS dbio_types; CREATE TEMP TABLE dbio_types \
         (t time, i interval, n inet, m macaddr, p point, r int4range, a int8[])",
    )
    .unwrap();
    let r = Range::new(Bound::Included(1), Bound::Unbounded);
    c.execute(
        "INSERT INTO dbio_types VALUES ($1, $2, $3, $4, $5, $6, $7)",
        &(
            Time::new(12, 0, 0, 0).unwrap(),
            Interval { months: 1, days: 2, micros: 3 },
            Inet::new("10.1.2.3".parse().unwrap(), 16).unwrap(),
            MacAddr([1, 2, 3, 4, 5, 6]),
            Point { x: 1.0, y: 2.0 },
            r,
            MultiArray { dims: &[1, 2], elems: &[1i64, 2][..] },
        ),
    )
    .unwrap();
    let text: String = c.query_scalar("SELECT dbio_types::text FROM dbio_types", &()).unwrap();
    assert_eq!(
        text,
        "(12:00:00,\"1 mon 2 days 00:00:00.000003\",10.1.2.3/16,01:02:03:04:05:06,\"(1,2)\",\"[1,)\",\"{{1,2}}\")"
    );
}

/// Numeric text sent in binary reads back as the server parses the same text.
#[test]
fn numerics_in_binary() {
    let Some(mut c) = conn() else { return };
    for s in [
        "0",
        "0.00",
        "-0",
        "1",
        "-1",
        "12.5",
        "-12.50",
        "0.0005",
        "123456789.123456789",
        "10000",
        "100000000",
        "99999999",
        "0.00010",
        "1.5e3",
        "1.5E-3",
        "5e-6",
        "-2.5e+10",
        "NaN",
        "Infinity",
        "-Infinity",
        ".5",
        "5.",
        "000123.4500",
        "1e-20",
        "31415926535897932384626433832795028841971.69399375105820974944",
    ] {
        let got: String = c.query_scalar("SELECT $1::numeric::text", &(Numeric(s.into()),)).unwrap();
        let want: String = c.query_scalar("SELECT $1::text::numeric::text", &(s,)).unwrap();
        assert_eq!(got, want, "{s}");
    }
    for bad in ["", "abc", "1.2.3", "1e", "--1", "1e9999"] {
        assert!(c.query_scalar::<String, _, _>("SELECT $1::numeric::text", &(Numeric(bad.into()),)).is_err(), "{bad}");
    }
}
