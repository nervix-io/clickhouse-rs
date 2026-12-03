use bytes::Bytes;
use clickhouse::{
    error::Error,
    query::{ExternalTable, ExternalTableSchema},
};
use futures_util::{StreamExt, stream};
use std::{convert::Infallible, io};

use crate::get_client;

#[tokio::test]
async fn reads_two_tables_with_query_parameters() {
    let left = ExternalTable::new(
        "lhs",
        ExternalTableSchema::Structure("id UInt64".into()),
        "TabSeparated",
        Bytes::from_static(b"10\n"),
    );
    let right = ExternalTable::new(
        "rhs",
        ExternalTableSchema::Types("UInt64".into()),
        "TabSeparated",
        Bytes::from_static(b"20\n"),
    );

    let result = get_client()
        .query_raw("SELECT lhs.id + rhs._1 + {offset: UInt64} FROM lhs CROSS JOIN rhs")
        .param("offset", 3_u64)
        .with_external_table(left)
        .with_external_table(right)
        .fetch_one::<u64>()
        .await
        .unwrap();

    assert_eq!(result, 33);
}

#[tokio::test]
async fn reads_an_external_table_with_long_parameterized_sql() {
    let table = ExternalTable::new(
        "numbers_in",
        ExternalTableSchema::Types("UInt64".into()),
        "TabSeparated",
        Bytes::from_static(b"10\n"),
    );
    // The SQL exceeds the server's 128 KiB form-field limit. The first split falls inside
    // a three-byte character if it does not account for UTF-8.
    let literal = "雪".repeat(60_000);
    let sql = format!("SELECT _1 + {{offset: UInt64}}, '{literal}' FROM numbers_in");

    let (value, text) = get_client()
        .query_raw(&sql)
        .param("offset", 3_u64)
        .with_external_table(table)
        .fetch_one::<(u64, String)>()
        .await
        .expect("the server should read the full query and the attached table");

    assert_eq!(value, 13);
    assert_eq!(text, literal);
}

#[tokio::test]
async fn empty_table_exists_only_for_its_query() {
    let client = get_client();
    let count = "SELECT count() FROM empty_input";
    let table = ExternalTable::new(
        "empty_input",
        ExternalTableSchema::Types("UInt64".into()),
        "RowBinary",
        Bytes::new(),
    );
    let result = client
        .query_raw(count)
        .with_external_table(table)
        .fetch_one::<u64>()
        .await
        .unwrap();

    assert_eq!(result, 0);
    assert!(client.query_raw(count).fetch_one::<u64>().await.is_err());
}

#[tokio::test]
async fn streams_a_large_table_again_for_a_cloned_query() {
    const ROWS_PER_CHUNK: usize = 16_384;
    const CHUNKS: u64 = 40;
    let chunk = Bytes::from(7_u64.to_le_bytes().repeat(ROWS_PER_CHUNK));
    let table = ExternalTable::from_stream(
        "numbers_in",
        ExternalTableSchema::Types("UInt64".into()),
        "RowBinary",
        move || {
            let chunk = chunk.clone();
            stream::iter(0..CHUNKS).map(move |_| Ok::<_, Infallible>(chunk.clone()))
        },
    );
    let query = get_client()
        .query_raw("SELECT sum(_1) FROM numbers_in")
        .with_external_table(table);

    let (left, right) = tokio::join!(query.clone().fetch_one::<u64>(), query.fetch_one::<u64>());
    let expected = 7 * CHUNKS * ROWS_PER_CHUNK as u64;
    assert_eq!(left.unwrap(), expected);
    assert_eq!(right.unwrap(), expected);
}

#[tokio::test]
async fn reports_a_structure_refused_by_clickhouse() {
    let table = ExternalTable::new(
        "malformed",
        ExternalTableSchema::Structure("value NotAType".into()),
        "TabSeparated",
        Bytes::from_static(b"1\n"),
    );
    let error = get_client()
        .query_raw("SELECT count() FROM malformed")
        .with_external_table(table)
        .fetch_one::<u64>()
        .await
        .unwrap_err();

    assert!(matches!(error, Error::BadResponse(_)), "{error}");
    assert!(error.to_string().contains("UNKNOWN_TYPE"), "{error}");
}

#[tokio::test]
async fn reports_a_stream_failure() {
    let table = ExternalTable::from_stream(
        "broken_input",
        ExternalTableSchema::Types("UInt64".into()),
        "RowBinary",
        || stream::iter([Err::<Bytes, _>(io::Error::other("input stream failed"))]),
    );
    let error = get_client()
        .query_raw("SELECT count() FROM broken_input")
        .with_external_table(table)
        .fetch_one::<u64>()
        .await
        .unwrap_err();

    assert!(matches!(error, Error::Network(_)), "{error}");
}
