use std::{
    borrow::Cow,
    sync::{Arc, LazyLock},
};

use hyper::{
    Request,
    header::{CONTENT_LENGTH, CONTENT_TYPE, TRANSFER_ENCODING},
    http::request::Builder,
};
use reqwest::multipart::Form;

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
    let mut form = add_text(Form::new(), "query", query)?;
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
    if value.contains(form.boundary()) {
        return Err(invalid_params(format!(
            "multipart boundary occurs in field {name:?}"
        )));
    }
    Ok(form.text(name, value))
}

pub(super) fn invalid_params(message: impl Into<String>) -> Error {
    Error::InvalidParams(Box::new(std::io::Error::new(
        std::io::ErrorKind::InvalidInput,
        message.into(),
    )))
}

#[cfg(test)]
mod tests {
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
                let error = add_text(form, name, value).unwrap_err();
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
        use http_body_util::BodyExt as _;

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
}
