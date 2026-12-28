//! Every driver is where its feature says, with both of its APIs. Which
//! crates a feature brings in is checked by ci/features.py.

/// Names a driver's connections: that they are here is the test.
macro_rules! drivers {
    ($($feature:literal $driver:ident,)*) => {$(
        #[cfg(feature = $feature)]
        #[test]
        fn $driver() {
            assert!(size_of::<dbio::$driver::Conn>() > 0);
            #[cfg(feature = "kinetio")]
            assert!(size_of::<dbio::$driver::kinetio::Conn>() > 0);
        }
    )*};
}

drivers! {
    "arangodb" arangodb,
    "cassandra" cassandra,
    "clickhouse" clickhouse,
    "cockroach" cockroach,
    "druid" druid,
    "elastic" elastic,
    "gremlin" gremlin,
    "hive" hive,
    "milvus" milvus,
    "mongo" mongo,
    "mssql" mssql,
    "mysql" mysql,
    "nebula" nebula,
    "neo4j" neo4j,
    "oracle" oracle,
    "postgres" postgres,
    "qdrant" qdrant,
    "redis" redis,
    "trino" trino,
    "weaviate" weaviate,
}
