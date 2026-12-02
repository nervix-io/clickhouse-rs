use std::{error::Error as StdError, sync::Arc};

use bytes::Bytes;
use futures_util::{Stream, TryStreamExt as _, stream::BoxStream};
use reqwest::{
    Body,
    multipart::{Form, Part},
};

/// The column definition ClickHouse uses to read an external table.
#[derive(Clone)]
pub enum ExternalTableSchema {
    /// A ClickHouse column declaration, for example "id UInt64, name String".
    Structure(String),
    /// A list of ClickHouse types, for example "UInt64, String".
    ///
    /// ClickHouse assigns the columns the names "_1", "_2", and so on.
    Types(String),
}

type Rows = BoxStream<'static, std::result::Result<Bytes, Box<dyn StdError + Send + Sync>>>;

#[derive(Clone)]
enum ExternalTableData {
    Bytes(Bytes),
    Stream(Arc<dyn Fn() -> Rows + Send + Sync>),
}

/// A named table uploaded for a single ClickHouse query.
#[derive(Clone)]
pub struct ExternalTable {
    name: String,
    schema: ExternalTableSchema,
    format: String,
    data: ExternalTableData,
}

impl ExternalTable {
    /// Attach rows that have already been encoded in the specified ClickHouse input format.
    pub fn new(
        name: impl Into<String>,
        schema: ExternalTableSchema,
        format: impl Into<String>,
        rows: Bytes,
    ) -> Self {
        Self {
            name: name.into(),
            schema,
            format: format.into(),
            data: ExternalTableData::Bytes(rows),
        }
    }

    /// Attach rows encoded as a stream of byte chunks in the specified ClickHouse input format.
    ///
    /// The driver asks for a fresh stream for each request, including when a query is cloned.
    /// Chunks can split rows and are sent in stream order.
    pub fn from_stream<S, E>(
        name: impl Into<String>,
        schema: ExternalTableSchema,
        format: impl Into<String>,
        stream: impl Fn() -> S + Send + Sync + 'static,
    ) -> Self
    where
        S: Stream<Item = std::result::Result<Bytes, E>> + Send + 'static,
        E: Into<Box<dyn StdError + Send + Sync>> + 'static,
    {
        Self {
            name: name.into(),
            schema,
            format: format.into(),
            data: ExternalTableData::Stream(Arc::new(move || {
                Box::pin(stream().map_err(Into::into))
            })),
        }
    }

    pub(super) fn name(&self) -> &str {
        &self.name
    }

    pub(super) fn settings(&self) -> [(String, Option<&str>); 3] {
        let (structure, types) = match &self.schema {
            ExternalTableSchema::Structure(value) => (Some(value.as_str()), None),
            ExternalTableSchema::Types(value) => (None, Some(value.as_str())),
        };
        [
            (format!("{}_structure", self.name), structure),
            (format!("{}_types", self.name), types),
            (format!("{}_format", self.name), Some(&self.format)),
        ]
    }

    pub(super) fn add_to(self, form: Form) -> Form {
        let body = match self.data {
            ExternalTableData::Bytes(rows) => Body::from(rows),
            ExternalTableData::Stream(rows) => Body::wrap_stream(rows()),
        };
        let part = Part::stream(body).file_name(self.name.clone());
        form.part(self.name, part)
    }
}
