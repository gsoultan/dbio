//! geometry, geography and hierarchyid read in place and written as text,
//! checked against the server's own. Skipped unless MSSQL_URL is set.

use dbio_mssql::{Conn, HierarchyId, Spatial};

fn conn() -> Option<Conn> {
    let u = std::env::var("MSSQL_URL").ok().filter(|u| !u.is_empty())?;
    Some(Conn::connect(&u).unwrap())
}

const GEOMETRIES: &[&str] = &[
    "POINT (1 2)",
    "POINT (1.5 -2.25 3 4)",
    "POINT (1 2 3)",
    "POINT (1 2 NULL 7)",
    "POINT EMPTY",
    "LINESTRING (0 0, 1 1)",
    "LINESTRING (0 0 1, 1 1 2, 2 0 3)",
    "LINESTRING EMPTY",
    "POLYGON ((0 0, 10 0, 10 10, 0 10, 0 0), (2 2, 3 2, 3 3, 2 2))",
    "POLYGON EMPTY",
    "MULTIPOINT ((1 2), (3 4))",
    "MULTIPOINT EMPTY",
    "MULTILINESTRING ((0 0, 1 1), (2 2, 3 3, 4 4))",
    "MULTIPOLYGON (((0 0, 1 0, 1 1, 0 0)), ((5 5, 6 5, 6 6, 5 5), (5.2 5.1, 5.8 5.1, 5.8 5.7, 5.2 5.1)))",
    "GEOMETRYCOLLECTION (POINT (1 2), LINESTRING (0 0, 1 1), POLYGON ((0 0, 1 0, 1 1, 0 0)))",
    "GEOMETRYCOLLECTION (POINT (1 2), GEOMETRYCOLLECTION (POINT (3 4), MULTIPOINT ((5 6), (7 8))), POINT EMPTY)",
    "GEOMETRYCOLLECTION EMPTY",
    "CIRCULARSTRING (0 0, 1 1, 2 0)",
    "CIRCULARSTRING (0 0, 1 1, 2 0, 3 -1, 4 0)",
    "COMPOUNDCURVE ((0 0, 1 0), CIRCULARSTRING (1 0, 2 1, 3 0), (3 0, 4 0, 5 0))",
    "COMPOUNDCURVE (CIRCULARSTRING (0 0, 1 1, 2 0), CIRCULARSTRING (2 0, 3 -1, 4 0))",
    "CURVEPOLYGON (CIRCULARSTRING (0 0, 2 2, 4 0, 2 -2, 0 0))",
    "CURVEPOLYGON (COMPOUNDCURVE ((0 0, 4 0), CIRCULARSTRING (4 0, 2 3, 0 0)), (1 0.5, 2 0.5, 2 1, 1 0.5))",
    "GEOMETRYCOLLECTION (CIRCULARSTRING (0 0, 1 1, 2 0), POINT (5 5))",
];

#[test]
fn geometry_reads_as_the_server_writes_it() {
    let Some(mut c) = conn() else { return };
    let mut wkt = String::new();
    for g in GEOMETRIES {
        {
            let mut rows = c
                .query(
                    "SELECT geometry::STGeomFromText(@p1, 4326) AS g, geometry::STGeomFromText(@p1, 4326).AsTextZM()",
                    &(*g,),
                )
                .unwrap();
            let row = rows.next().unwrap().unwrap();
            let v: Spatial<'_> = row.get(0).unwrap();
            assert_eq!(v.srid(), 4326);
            assert!(!v.is_geography());
            wkt.clear();
            v.write_wkt(&mut wkt).unwrap_or_else(|e| panic!("{g} {e} {:02x?}", v.raw()));
            let text: String = row.get(1).unwrap();
            assert_eq!(wkt, text, "{g}");
            // Broken copies fail, or read as something, and never panic.
            let raw = v.raw().to_vec();
            for cut in 0..raw.len() {
                let _ = Spatial::new(&raw[..cut], false).write_wkt(&mut String::new());
            }
            let mut b = raw.clone();
            for i in 0..b.len() {
                for x in [0x01u8, 0x80, 0xff] {
                    b[i] ^= x;
                    let _ = Spatial::new(&b, i % 2 == 0).write_wkt(&mut String::new());
                    b[i] ^= x;
                }
            }
        }
    }
}

#[test]
fn geography_puts_longitude_first() {
    let Some(mut c) = conn() else { return };
    for g in [
        "POINT (-122.34 47.65)",
        "LINESTRING (-122.36 47.656, -122.343 47.656)",
        "POLYGON ((-122.358 47.653, -122.348 47.649, -122.348 47.658, -122.358 47.658, -122.358 47.653))",
        "FULLGLOBE",
        "CIRCULARSTRING (-122.358 47.653, -122.348 47.649, -122.348 47.658)",
    ] {
        let mut rows = c
            .query(
                "SELECT geography::STGeomFromText(@p1, 4326), geography::STGeomFromText(@p1, 4326).AsTextZM()",
                &(g,),
            )
            .unwrap();
        let row = rows.next().unwrap().unwrap();
        let v: Spatial<'_> = row.get(0).unwrap();
        assert!(v.is_geography());
        assert_eq!(v.srid(), 4326);
        let text: String = row.get(1).unwrap();
        assert_eq!(v.to_string(), text, "{g}");
    }
}

#[test]
fn hierarchyid_reads_as_its_path() {
    let Some(mut c) = conn() else { return };
    let mut paths = vec!["/".to_string()];
    for v in [0i64, 1, 3, 4, 7, 8, 15, 16, 79, 80, 1103, 1104, 5199, 5200, 4294972495, 4294972496, 281479271683151] {
        paths.push(format!("/{v}/"));
        if v < 281479271683151 {
            paths.push(format!("/{v}.{v}/1/"));
        }
    }
    for v in [-1i64, -8, -9, -72, -73, -4168, -4169, -4294971464, -4294971465, -281479271682120] {
        paths.push(format!("/{v}/"));
        paths.push(format!("/2/{v}.3.{v}/"));
    }
    for p in &paths {
        let mut rows =
            c.query("SELECT hierarchyid::Parse(@p1), hierarchyid::Parse(@p1).GetLevel()", &(p.as_str(),)).unwrap();
        let row = rows.next().unwrap().unwrap();
        let h: HierarchyId<'_> = row.get(0).unwrap();
        assert_eq!(&h.to_string(), p);
        let level: i16 = row.get(1).unwrap();
        assert_eq!(h.level().unwrap(), level as usize);
        assert!(row.get::<Spatial<'_>, _>(0).is_err());
    }
    let mut rows = c.query("SELECT geometry::Point(1, 2, 0)", &()).unwrap();
    let row = rows.next().unwrap().unwrap();
    assert!(row.get::<HierarchyId<'_>, _>(0).is_err());
}
