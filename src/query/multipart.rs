use std::{
    borrow::Cow,
    sync::{Arc, LazyLock},
};

use bytes::Bytes;
use hyper::{
    Request,
    header::{CONTENT_LENGTH, CONTENT_TYPE, TRANSFER_ENCODING},
    http::request::Builder,
};
use reqwest::multipart::{Form, Part};

use crate::{
    error::{Error, Result},
    request_body::RequestBody,
};

use super::ExternalTable;

// Reqwest builds the multipart body and its framing headers. The configured ClickHouse
// Hyper client sends the resulting request, using its existing transport and credentials.
static MULTIPART_CLIENT: LazyLock<std::result::Result<reqwest::Client, Arc<reqwest::Error>>> =
    LazyLock::new(|| {
        reqwest::Client::builder()
            .no_proxy()
            .build()
            .map_err(Arc::new)
    });

pub(super) fn build_body(
    builder: &mut Builder,
    query: String,
    parameters: &[(&str, &str)],
    tables: Vec<ExternalTable>,
) -> Result<RequestBody> {
    let mut form = add_query(Form::new(), query)?;
    for &(name, value) in parameters {
        if !is_valid_parameter_field_name(name) {
            return Err(invalid_params(format!(
                "invalid ClickHouse query parameter name: {name:?}"
            )));
        }
        form = add_text(form, name.to_owned(), value.to_owned())?;
    }
    for table in tables {
        form = table.add_to(form);
    }

    let client = MULTIPART_CLIENT
        .as_ref()
        .map_err(|error| Error::InvalidParams(Box::new(Arc::clone(error))))?;
    let request = client
        .post("http://localhost")
        .multipart(form)
        .build()
        .map_err(|error| Error::InvalidParams(Box::new(error.without_url())))?;
    let request = Request::<reqwest::Body>::try_from(request)
        .map_err(|error| Error::InvalidParams(Box::new(error.without_url())))?;
    let (mut parts, body) = request.into_parts();
    if let Some(headers) = builder.headers_mut() {
        headers.remove(CONTENT_LENGTH);
        headers.remove(TRANSFER_ENCODING);
        headers.remove(CONTENT_TYPE);
        for name in [CONTENT_TYPE, CONTENT_LENGTH] {
            if let Some(value) = parts.headers.remove(&name) {
                headers.insert(name, value);
            }
        }
    }

    Ok(RequestBody::multipart(body))
}

/// The default of the server's `http_max_field_value_size` setting.
const MAX_QUERY_FIELD_LEN: usize = 128 * 1024;

fn add_query(mut form: Form, query: String) -> Result<Form> {
    check_text(&form, "query", &query)?;
    if query.len() <= MAX_QUERY_FIELD_LEN {
        return Ok(form.text("query", query));
    }

    // Split the owned bytes without copying the SQL. Each part still has a known length.
    let lengths = query_fields(&query).map(str::len).collect::<Vec<_>>();
    let mut query = Bytes::from(query);
    for length in lengths {
        form = form.part("query", Part::stream(query.split_to(length)));
    }
    Ok(form)
}

/// Splits SQL at character boundaries. ClickHouse joins the `query` fields in order.
fn query_fields(query: &str) -> impl Iterator<Item = &str> {
    let mut rest = Some(query);
    std::iter::from_fn(move || {
        let query = rest?;
        if query.len() <= MAX_QUERY_FIELD_LEN {
            rest = None;
            return Some(query);
        }

        let mut end = MAX_QUERY_FIELD_LEN;
        while !query.is_char_boundary(end) {
            end -= 1;
        }
        let (field, tail) = query.split_at(end);
        rest = Some(tail);
        Some(field)
    })
}

fn is_valid_parameter_field_name(field_name: &str) -> bool {
    let Some(name) = field_name.strip_prefix("param_") else {
        return false;
    };
    let mut chars = name.bytes();
    matches!(chars.next(), Some(b'a'..=b'z' | b'A'..=b'Z' | b'_'))
        && chars.all(|byte| byte.is_ascii_alphanumeric() || byte == b'_')
}

fn add_text(form: Form, name: impl Into<Cow<'static, str>>, value: String) -> Result<Form> {
    let name = name.into();
    check_text(&form, &name, &value)?;
    Ok(form.text(name, value))
}

fn check_text(form: &Form, name: &str, value: &str) -> Result<()> {
    if value.contains(form.boundary()) {
        return Err(invalid_params(format!(
            "multipart boundary occurs in field {name:?}"
        )));
    }
    Ok(())
}

pub(super) fn invalid_params(message: impl Into<String>) -> Error {
    Error::InvalidParams(Box::new(std::io::Error::new(
        std::io::ErrorKind::InvalidInput,
        message.into(),
    )))
}

#[cfg(test)]
mod tests {
    use http_body_util::BodyExt as _;

    use super::*;

    #[test]
    fn post_query_params_boundary_collisions() {
        for name in ["query", "param_value"] {
            for (prefix, suffix) in [
                ("", ""),
                ("--", "at-the-start"),
                ("before\r\n--", "after"),
                ("before\n--", "after"),
                ("before", "after"),
            ] {
                let form = Form::new();
                let value = format!("{prefix}{}{suffix}", form.boundary());
                let error = if name == "query" {
                    add_query(form, value).unwrap_err()
                } else {
                    add_text(form, name, value).unwrap_err()
                };
                assert!(matches!(error, Error::InvalidParams(_)));
            }
        }
    }

    #[test]
    fn post_query_params_identifier_validation() {
        for name in ["param_a", "param_A9", "param__"] {
            assert!(is_valid_parameter_field_name(name), "{name}");
        }
        for name in [
            "param_",
            "param_9a",
            "param_a-b",
            "param_a\nb",
            "param_a\rb",
            "param_a\0b",
            "param_a\"b",
            "param_a\\b",
        ] {
            assert!(!is_valid_parameter_field_name(name), "{name:?}");
            let result = build_body(
                &mut Request::builder(),
                "SELECT 1".to_owned(),
                &[(name, "value")],
                Vec::new(),
            );
            assert!(matches!(result, Err(Error::InvalidParams(_))), "{name:?}");
        }
    }

    #[tokio::test]
    async fn parameter_forms_preserve_length_and_use_distinct_boundaries() {
        let mut first_type = None;
        let names = (0..1_000)
            .map(|index| format!("param_p{index}"))
            .collect::<Vec<_>>();
        let parameters = names
            .iter()
            .enumerate()
            .map(|(index, name)| (name.as_str(), if index % 2 == 0 { "" } else { "雪" }))
            .collect::<Vec<_>>();
        for _ in 0..2 {
            let mut builder = Request::builder();
            let body = build_body(
                &mut builder,
                "SELECT 'é'".to_owned(),
                &parameters,
                Vec::new(),
            )
            .unwrap();
            let request = builder.body(body).unwrap();
            let content_type = request.headers()[CONTENT_TYPE].clone();
            let length: usize = request.headers()[CONTENT_LENGTH]
                .to_str()
                .unwrap()
                .parse()
                .unwrap();
            let body = request.into_body().collect().await.unwrap().to_bytes();
            assert_eq!(length, body.len());
            assert!(std::str::from_utf8(&body).unwrap().contains("SELECT 'é'"));
            if let Some(previous) = first_type.replace(content_type.clone()) {
                assert_ne!(previous, content_type);
            }
        }
    }

    #[tokio::test]
    async fn post_query_params_large_query_multipart_body() {
        const MAX: usize = MAX_QUERY_FIELD_LEN;
        let query = format!("SELECT '{}'", "x".repeat(2 * MAX));
        let mut builder = Request::builder();
        let body = build_body(
            &mut builder,
            query.clone(),
            &[("param_a", "first")],
            Vec::new(),
        )
        .unwrap();
        let headers = builder.headers_ref().unwrap();
        let boundary = headers[CONTENT_TYPE]
            .to_str()
            .unwrap()
            .strip_prefix("multipart/form-data; boundary=")
            .unwrap();
        let length: usize = headers[CONTENT_LENGTH].to_str().unwrap().parse().unwrap();
        let body = body.collect().await.unwrap().to_bytes();
        let mut expected = String::new();
        for field in [&query[..MAX], &query[MAX..2 * MAX], &query[2 * MAX..]] {
            expected.push_str(&format!(
                "--{boundary}\r\nContent-Disposition: form-data; name=\"query\"\r\n\r\n{field}\r\n"
            ));
        }
        expected.push_str(&format!(
            "--{boundary}\r\nContent-Disposition: form-data; name=\"param_a\"\r\n\r\nfirst\r\n\
             --{boundary}--\r\n"
        ));

        assert_eq!(length, body.len());
        assert_eq!(body, expected.as_bytes());
    }

    #[test]
    fn post_query_params_query_fields() {
        const MAX: usize = MAX_QUERY_FIELD_LEN;
        let x = |len| "x".repeat(len);
        for (query, field_lens) in [
            (String::new(), vec![0]),
            ("SELECT 1".to_owned(), vec![8]),
            (x(MAX), vec![MAX]),
            (x(MAX + 1), vec![MAX, 1]),
            (x(3 * MAX), vec![MAX, MAX, MAX]),
            (format!("{}😀", x(MAX - 4)), vec![MAX]),
            (format!("{}😀", x(MAX - 3)), vec![MAX - 3, 4]),
            (format!("{}😀", x(MAX - 2)), vec![MAX - 2, 4]),
            (format!("{}😀", x(MAX - 1)), vec![MAX - 1, 4]),
            (format!("{}😀{}", x(MAX - 1), x(MAX)), vec![MAX - 1, MAX, 4]),
        ] {
            let fields = query_fields(&query).collect::<Vec<_>>();
            let lens = fields.iter().map(|field| field.len()).collect::<Vec<_>>();
            assert_eq!(lens, field_lens, "query of {} bytes", query.len());
            assert_eq!(fields.concat(), query);
        }
    }
}
