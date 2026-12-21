//! A plain HTTP/1.1 transport for [`AgentClient`], for a NautilusTrader gateway on a trusted
//! loopback (for example a pod port reached through `kubectl port-forward`).
//!
//! The gateway serves three routes:
//!
//! - `GET /v1/observation` returns an [`Observation`].
//! - `POST /v1/proposals` takes a [`LiveProposalRequest`] and returns a [`ProposalResponse`].
//! - `GET /v1/receipts/<request_id>` returns the request's current [`ProposalResponse`].
//!
//! The transport uses only the standard library, one connection per call, and closes it after the
//! response. It carries no authority: the gateway revalidates every request.

use std::{
    io::{Read, Write},
    net::TcpStream,
    time::Duration,
};

use crate::{
    client::{AgentClient, ClientError, ClientFuture},
    protocol::{
        identity::RequestId, live::LiveProposalRequest, observation::Observation,
        receipt::ProposalResponse,
    },
};

/// Talks to a NautilusTrader agent gateway at `host:port` over plain HTTP.
#[derive(Clone, Debug)]
pub struct HttpAgentClient {
    addr: String,
    timeout: Duration,
}

impl HttpAgentClient {
    /// Creates a client for the gateway at `addr` (`host:port`).
    #[must_use]
    pub fn new(addr: impl Into<String>, timeout: Duration) -> Self {
        Self {
            addr: addr.into(),
            timeout,
        }
    }

    /// Fetches a fresh observation and validates its structure and digest.
    pub fn observe(&self) -> Result<Observation, ClientError> {
        let (_, body) = self.call("GET", "/v1/observation", None)?;
        let observation: Observation = decode(&body)?;
        observation.validate().map_err(|e| ClientError::Decoding {
            message: format!("observation failed validation: {e}"),
        })?;
        Ok(observation)
    }

    fn call(
        &self,
        method: &str,
        path: &str,
        body: Option<&[u8]>,
    ) -> Result<(u16, Vec<u8>), ClientError> {
        let transport = |e: std::io::Error| ClientError::Transport {
            message: format!("{}: {e}", self.addr),
        };
        let mut stream = TcpStream::connect(&self.addr).map_err(transport)?;
        stream.set_read_timeout(Some(self.timeout)).map_err(transport)?;
        stream.set_write_timeout(Some(self.timeout)).map_err(transport)?;
        let body = body.unwrap_or_default();
        let head = format!(
            "{method} {path} HTTP/1.1\r\nHost: {}\r\nContent-Type: application/json\r\n\
             Content-Length: {}\r\nConnection: close\r\n\r\n",
            self.addr,
            body.len()
        );
        stream.write_all(head.as_bytes()).map_err(transport)?;
        stream.write_all(body).map_err(transport)?;
        let mut raw = Vec::new();
        stream.read_to_end(&mut raw).map_err(transport)?;
        split_response(&raw)
    }
}

impl AgentClient for HttpAgentClient {
    fn submit<'a>(
        &'a self,
        request: &'a LiveProposalRequest,
    ) -> ClientFuture<'a, ProposalResponse> {
        Box::pin(async move {
            let body = serde_json::to_vec(request).map_err(|e| ClientError::Decoding {
                message: format!("request encoding failed: {e}"),
            })?;
            let (_, body) = self.call("POST", "/v1/proposals", Some(&body))?;
            decode(&body)
        })
    }

    fn receipt<'a>(&'a self, request_id: &'a RequestId) -> ClientFuture<'a, ProposalResponse> {
        Box::pin(async move {
            let (_, body) = self.call("GET", &format!("/v1/receipts/{request_id}"), None)?;
            decode(&body)
        })
    }
}

fn decode<T: serde::de::DeserializeOwned>(body: &[u8]) -> Result<T, ClientError> {
    serde_json::from_slice(body).map_err(|e| ClientError::Decoding {
        message: format!("{e}: {}", String::from_utf8_lossy(&body[..body.len().min(200)])),
    })
}

/// Splits a complete `Connection: close` HTTP/1.1 response into its status and body.
fn split_response(raw: &[u8]) -> Result<(u16, Vec<u8>), ClientError> {
    let malformed = |what: &str| ClientError::Decoding {
        message: format!("malformed HTTP response: {what}"),
    };
    let end = raw
        .windows(4)
        .position(|w| w == b"\r\n\r\n")
        .ok_or_else(|| malformed("no header terminator"))?;
    let head = std::str::from_utf8(&raw[..end]).map_err(|_| malformed("non-UTF-8 header"))?;
    let status = head
        .split_whitespace()
        .nth(1)
        .and_then(|s| s.parse::<u16>().ok())
        .ok_or_else(|| malformed("no status code"))?;
    Ok((status, raw[end + 4..].to_vec()))
}

#[cfg(test)]
mod tests {
    use rstest::rstest;

    use super::*;

    #[rstest]
    fn test_split_response_returns_status_and_body() {
        let raw = b"HTTP/1.1 400 ERR\r\nContent-Length: 2\r\nConnection: close\r\n\r\n{}";
        assert_eq!(split_response(raw).unwrap(), (400, b"{}".to_vec()));
    }

    #[rstest]
    fn test_split_response_rejects_a_truncated_header() {
        assert!(split_response(b"HTTP/1.1 200 OK\r\n").is_err());
    }
}
