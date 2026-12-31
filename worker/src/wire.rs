//! Minimal PostgreSQL v3 wire client for simple queries and logical replication.

use postgres_protocol::authentication::sasl::{ChannelBinding, SCRAM_SHA_256, ScramSha256};
use rustls::pki_types::ServerName;
use rustls::{ClientConfig, ClientConnection, RootCertStore, StreamOwned};
use std::fs::File;
use std::io::{self, Read, Write};
use std::net::{IpAddr, Shutdown, TcpStream, ToSocketAddrs};
use std::path::PathBuf;
use std::sync::Arc;
use std::time::{Duration, Instant};

const CONNECT_TIMEOUT: Duration = Duration::from_secs(5);

#[derive(Clone, Debug)]
pub struct TlsConfig {
    root_certificate: PathBuf,
    server_name: Option<String>,
}

impl TlsConfig {
    pub fn verify_full(root_certificate: impl Into<PathBuf>, server_name: Option<String>) -> Self {
        Self {
            root_certificate: root_certificate.into(),
            server_name,
        }
    }
}

#[derive(Debug)]
pub enum Error {
    Io(io::Error),
    Protocol(String),
    Server(String),
    ServerStarting(String),
}

impl std::fmt::Display for Error {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            Self::Io(error) => write!(f, "I/O error: {error}"),
            Self::Protocol(message) => write!(f, "protocol error: {message}"),
            Self::Server(message) | Self::ServerStarting(message) => {
                write!(f, "PostgreSQL error: {message}")
            }
        }
    }
}

impl std::error::Error for Error {}

impl From<io::Error> for Error {
    fn from(value: io::Error) -> Self {
        Self::Io(value)
    }
}

pub struct Client {
    stream: Transport,
    reader: MessageReader,
    trace: Option<crate::trace::QueryTrace>,
    last_query_sqlstate: Option<String>,
    idle_after_error: bool,
}

enum Transport {
    Plain(TcpStream),
    Tls(Box<StreamOwned<ClientConnection, TcpStream>>),
}

impl Read for Transport {
    fn read(&mut self, buffer: &mut [u8]) -> io::Result<usize> {
        match self {
            Self::Plain(stream) => stream.read(buffer),
            Self::Tls(stream) => stream.read(buffer),
        }
    }
}

impl Write for Transport {
    fn write(&mut self, buffer: &[u8]) -> io::Result<usize> {
        match self {
            Self::Plain(stream) => stream.write(buffer),
            Self::Tls(stream) => stream.write(buffer),
        }
    }

    fn flush(&mut self) -> io::Result<()> {
        match self {
            Self::Plain(stream) => stream.flush(),
            Self::Tls(stream) => stream.flush(),
        }
    }
}

impl Client {
    pub fn connect(
        address: impl ToSocketAddrs,
        user: &str,
        database: &str,
        replication: bool,
    ) -> Result<Self, Error> {
        Self::connect_authenticated(address, user, database, replication, None)
    }

    pub fn connect_authenticated(
        address: impl ToSocketAddrs,
        user: &str,
        database: &str,
        replication: bool,
        password: Option<&str>,
    ) -> Result<Self, Error> {
        Self::connect_named_authenticated(
            address,
            user,
            database,
            replication,
            "lake-replication-worker",
            password,
        )
    }

    pub fn connect_named(
        address: impl ToSocketAddrs,
        user: &str,
        database: &str,
        replication: bool,
        application_name: &str,
    ) -> Result<Self, Error> {
        Self::connect_named_authenticated(
            address,
            user,
            database,
            replication,
            application_name,
            None,
        )
    }

    pub fn connect_named_authenticated(
        address: impl ToSocketAddrs,
        user: &str,
        database: &str,
        replication: bool,
        application_name: &str,
        password: Option<&str>,
    ) -> Result<Self, Error> {
        let trace = crate::trace::QueryTrace::from_env(database, application_name);
        let stream = connect_tcp(address, CONNECT_TIMEOUT)?;
        stream.set_nodelay(true)?;
        stream.set_read_timeout(Some(CONNECT_TIMEOUT))?;
        stream.set_write_timeout(Some(CONNECT_TIMEOUT))?;
        Self::startup(
            Transport::Plain(stream),
            user,
            database,
            replication,
            application_name,
            password,
            trace,
        )
    }

    pub fn connect_named_secure(
        address: &str,
        user: &str,
        database: &str,
        replication: bool,
        application_name: &str,
        password: Option<&str>,
        tls: Option<&TlsConfig>,
    ) -> Result<Self, Error> {
        let trace = crate::trace::QueryTrace::from_env(database, application_name);
        let stream = connect_tcp(address, CONNECT_TIMEOUT)?;
        stream.set_nodelay(true)?;
        stream.set_read_timeout(Some(CONNECT_TIMEOUT))?;
        stream.set_write_timeout(Some(CONNECT_TIMEOUT))?;
        let stream = match tls {
            None => Transport::Plain(stream),
            Some(tls) => Transport::Tls(Box::new(tls_stream(stream, address, tls)?)),
        };
        Self::startup(
            stream,
            user,
            database,
            replication,
            application_name,
            password,
            trace,
        )
    }

    pub fn connect_secure(
        address: &str,
        user: &str,
        database: &str,
        replication: bool,
        password: Option<&str>,
        tls: Option<&TlsConfig>,
    ) -> Result<Self, Error> {
        Self::connect_named_secure(
            address,
            user,
            database,
            replication,
            "lake-replication-worker",
            password,
            tls,
        )
    }

    fn startup(
        mut stream: Transport,
        user: &str,
        database: &str,
        replication: bool,
        application_name: &str,
        password: Option<&str>,
        trace: Option<crate::trace::QueryTrace>,
    ) -> Result<Self, Error> {
        let mut body = Vec::new();
        body.extend(196_608_u32.to_be_bytes());
        parameter(&mut body, "user", user);
        parameter(&mut body, "database", database);
        parameter(&mut body, "application_name", application_name);
        // Do not inherit role/database defaults for SQL parsing or encoding.
        parameter(&mut body, "client_encoding", "UTF8");
        parameter(&mut body, "options", "-c standard_conforming_strings=on");
        if replication {
            parameter(&mut body, "replication", "database");
        }
        body.push(0);
        let length = u32::try_from(body.len() + 4)
            .map_err(|_| Error::Protocol("startup packet is too large".into()))?;
        stream.write_all(&length.to_be_bytes())?;
        stream.write_all(&body)?;

        let mut client = Self {
            stream,
            reader: MessageReader::default(),
            trace,
            last_query_sqlstate: None,
            idle_after_error: false,
        };
        let mut scram = None;
        let mut scram_verified = false;
        let mut authentication_ok = false;
        loop {
            let (tag, body) = client.read_message()?;
            match tag {
                b'R' if read_u32(&body, 0)? == 0 => {
                    if scram.is_some() && !scram_verified {
                        return Err(Error::Protocol(
                            "PostgreSQL skipped SCRAM server verification".into(),
                        ));
                    }
                    authentication_ok = true;
                }
                b'R' if read_u32(&body, 0)? == 10 => {
                    if scram.is_some() || authentication_ok {
                        return Err(Error::Protocol("unexpected SCRAM start".into()));
                    }
                    let password = password.ok_or_else(|| {
                        Error::Protocol(
                            "PostgreSQL requested SCRAM-SHA-256 but no password was configured"
                                .into(),
                        )
                    })?;
                    if !sasl_mechanisms(&body[4..])?.contains(&SCRAM_SHA_256) {
                        return Err(Error::Protocol(
                            "PostgreSQL did not offer SCRAM-SHA-256 authentication".into(),
                        ));
                    }
                    let state =
                        ScramSha256::new(password.as_bytes(), ChannelBinding::unsupported());
                    let mut response = nul_terminated(SCRAM_SHA_256);
                    response.extend(
                        i32::try_from(state.message().len())
                            .map_err(|_| Error::Protocol("SCRAM message is too large".into()))?
                            .to_be_bytes(),
                    );
                    response.extend(state.message());
                    client.send_message(b'p', &response)?;
                    scram = Some(state);
                }
                b'R' if read_u32(&body, 0)? == 11 => {
                    let state = scram
                        .as_mut()
                        .ok_or_else(|| Error::Protocol("unexpected SCRAM continuation".into()))?;
                    state
                        .update(body.get(4..).ok_or_else(|| {
                            Error::Protocol("truncated SCRAM continuation".into())
                        })?)
                        .map_err(|error| {
                            Error::Protocol(format!("invalid SCRAM continuation: {error}"))
                        })?;
                    client.send_message(b'p', state.message())?;
                }
                b'R' if read_u32(&body, 0)? == 12 => {
                    scram
                        .as_mut()
                        .ok_or_else(|| Error::Protocol("unexpected SCRAM final message".into()))?
                        .finish(body.get(4..).ok_or_else(|| {
                            Error::Protocol("truncated SCRAM final message".into())
                        })?)
                        .map_err(|error| {
                            Error::Protocol(format!("SCRAM server verification failed: {error}"))
                        })?;
                    scram_verified = true;
                }
                b'R' => {
                    return Err(Error::Protocol(format!(
                        "unsupported PostgreSQL authentication method {}",
                        read_u32(&body, 0)?
                    )));
                }
                b'K' => {
                    if let Some(trace) = &mut client.trace {
                        trace.backend_pid = read_u32(&body, 0)?;
                    }
                }
                b'S' | b'N' => {}
                b'E' => {
                    let message = error_message(&body);
                    return Err(match error_sqlstate(&body).as_deref() {
                        Some("57P01" | "57P02" | "57P03") => Error::ServerStarting(message),
                        _ => Error::Server(message),
                    });
                }
                b'Z' if authentication_ok => break,
                b'Z' => {
                    return Err(Error::Protocol(
                        "PostgreSQL became ready before authentication completed".into(),
                    ));
                }
                other => {
                    return Err(Error::Protocol(format!(
                        "unexpected startup message {other:#x}"
                    )));
                }
            }
        }
        let socket = match &client.stream {
            Transport::Plain(stream) => stream,
            Transport::Tls(stream) => &stream.sock,
        };
        socket.set_read_timeout(None)?;
        socket.set_write_timeout(None)?;
        if let Some(trace) = &client.trace {
            trace.connected();
        }
        Ok(client)
    }

    pub fn set_read_timeout(&self, timeout: Option<Duration>) -> Result<(), Error> {
        match &self.stream {
            Transport::Plain(stream) => stream.set_read_timeout(timeout)?,
            Transport::Tls(stream) => stream.sock.set_read_timeout(timeout)?,
        }
        Ok(())
    }

    /// Close a connection whose protocol state/outcome can no longer be trusted.
    pub fn abort(&mut self) {
        let _ = match &mut self.stream {
            Transport::Plain(stream) => stream.shutdown(Shutdown::Both),
            Transport::Tls(stream) => stream.sock.shutdown(Shutdown::Both),
        };
    }

    pub fn simple_query(&mut self, sql: &str) -> Result<Vec<Vec<Option<String>>>, Error> {
        self.simple_query_named("query", sql)
    }

    pub fn simple_query_named(
        &mut self,
        operation: &'static str,
        sql: &str,
    ) -> Result<Vec<Vec<Option<String>>>, Error> {
        self.simple_query_phase(operation, "message", sql)
    }

    pub fn simple_query_phase(
        &mut self,
        operation: &'static str,
        phase: &'static str,
        sql: &str,
    ) -> Result<Vec<Vec<Option<String>>>, Error> {
        let timing = self.trace.as_mut().map(|trace| {
            trace.sequence += 1;
            std::time::Instant::now()
        });
        let result = self.simple_query_inner(sql);
        if let (Some(trace), Some(started)) = (&self.trace, timing) {
            let status = match &result {
                Ok(_) => "ok",
                Err(Error::Server(_) | Error::ServerStarting(_)) => "server_error",
                Err(Error::Protocol(_)) => "protocol_error",
                Err(Error::Io(_)) => "io_error",
            };
            trace.emit(operation, phase, started.elapsed().as_micros(), status);
        }
        result
    }

    /// SQLSTATE from the most recent simple-query server error, populated
    /// only after ReadyForQuery. Transport/protocol failures never authorize replay.
    pub fn last_query_sqlstate(&self) -> Option<&str> {
        self.last_query_sqlstate.as_deref()
    }

    pub(crate) fn idle_after_error(&self) -> bool {
        self.idle_after_error
    }

    fn simple_query_inner(&mut self, sql: &str) -> Result<Vec<Vec<Option<String>>>, Error> {
        self.last_query_sqlstate = None;
        self.idle_after_error = false;
        self.send_message(b'Q', nul_terminated(sql).as_slice())?;
        let mut rows = Vec::new();
        let mut server_error = None;
        let mut server_code = None;
        loop {
            let (tag, body) = self.read_message()?;
            if server_error.is_some() {
                match tag {
                    b'N' | b'C' | b'I' => continue,
                    b'Z' => {
                        if body.len() == 1 && matches!(body[0], b'I' | b'T' | b'E') {
                            self.last_query_sqlstate = server_code;
                            self.idle_after_error = body[0] == b'I';
                        }
                        return Err(server_error.take().unwrap());
                    }
                    _ => continue,
                }
            }
            match tag {
                b'D' => rows.push(data_row(&body)?),
                // SET of a reported session setting (including
                // standard_conforming_strings) emits ParameterStatus.
                b'T' | b'C' | b'I' | b'N' | b'S' => {}
                b'E' => {
                    server_code = error_sqlstate(&body);
                    server_error = Some(Error::Server(error_message(&body)));
                }
                b'Z' => return Ok(rows),
                other => {
                    return Err(Error::Protocol(format!(
                        "unexpected query message {other:#x}"
                    )));
                }
            }
        }
    }

    pub fn copy_out<F>(&mut self, sql: &str, mut consume: F) -> Result<(), Error>
    where
        F: FnMut(&[u8]) -> Result<(), Error>,
    {
        self.send_message(b'Q', nul_terminated(sql).as_slice())?;
        let mut copying = false;
        loop {
            let (tag, body) = self.read_message()?;
            match tag {
                b'H' if !copying => copying = true,
                b'd' if copying => consume(&body)?,
                b'c' if copying => copying = false,
                b'C' | b'N' => {}
                b'E' => return Err(Error::Server(error_message(&body))),
                b'Z' if !copying => return Ok(()),
                other => {
                    return Err(Error::Protocol(format!(
                        "unexpected COPY OUT message {other:#x}"
                    )));
                }
            }
        }
    }

    pub fn start_replication(&mut self, command: &str) -> Result<(), Error> {
        self.send_message(b'Q', nul_terminated(command).as_slice())?;
        loop {
            let (tag, body) = self.read_message()?;
            match tag {
                b'W' => return Ok(()),
                b'N' => {}
                b'E' => return Err(Error::Server(error_message(&body))),
                other => {
                    return Err(Error::Protocol(format!(
                        "expected CopyBothResponse, got {other:#x}"
                    )));
                }
            }
        }
    }

    pub fn read_copy_data(&mut self) -> Result<Vec<u8>, Error> {
        self.last_query_sqlstate = None;
        self.idle_after_error = false;
        loop {
            let (tag, body) = self.read_message()?;
            match tag {
                b'd' => return Ok(body),
                b'N' => {}
                b'E' => {
                    self.last_query_sqlstate = error_sqlstate(&body);
                    return Err(Error::Server(error_message(&body)));
                }
                other => {
                    return Err(Error::Protocol(format!(
                        "unexpected replication message {other:#x}"
                    )));
                }
            }
        }
    }

    pub fn standby_status(&mut self, lsn: u64) -> Result<(), Error> {
        let mut body = Vec::with_capacity(34);
        body.push(b'r');
        body.extend(lsn.to_be_bytes());
        body.extend(lsn.to_be_bytes());
        body.extend(lsn.to_be_bytes());
        body.extend(postgres_now_micros().to_be_bytes());
        body.push(0);
        self.send_message(b'd', &body)
    }

    fn send_message(&mut self, tag: u8, body: &[u8]) -> Result<(), Error> {
        let length = u32::try_from(body.len() + 4)
            .map_err(|_| Error::Protocol("message is too large".into()))?;
        self.stream.write_all(&[tag])?;
        self.stream.write_all(&length.to_be_bytes())?;
        self.stream.write_all(body)?;
        self.stream.flush()?;
        Ok(())
    }

    fn read_message(&mut self) -> Result<(u8, Vec<u8>), Error> {
        self.reader.read(&mut self.stream)
    }
}

// Keep framing state across socket timeouts, including those inside TLS reads.
// read_exact cannot report how many bytes it consumed before a timeout.
#[derive(Default)]
struct MessageReader {
    header: [u8; 5],
    header_read: usize,
    body: Vec<u8>,
    body_read: usize,
}

impl MessageReader {
    fn read(&mut self, stream: &mut impl Read) -> Result<(u8, Vec<u8>), Error> {
        read_remaining(stream, &mut self.header, &mut self.header_read)?;
        let length = u32::from_be_bytes(self.header[1..5].try_into().unwrap());
        if !(4..=64 * 1024 * 1024).contains(&length) {
            return Err(Error::Protocol(format!("invalid message length {length}")));
        }
        self.body.resize(length as usize - 4, 0);
        read_remaining(stream, &mut self.body, &mut self.body_read)?;
        let result = (self.header[0], std::mem::take(&mut self.body));
        self.header_read = 0;
        self.body_read = 0;
        Ok(result)
    }
}

fn read_remaining(stream: &mut impl Read, buffer: &mut [u8], offset: &mut usize) -> io::Result<()> {
    while *offset < buffer.len() {
        match stream.read(&mut buffer[*offset..]) {
            Ok(0) => {
                return Err(io::Error::new(
                    io::ErrorKind::UnexpectedEof,
                    "incomplete PostgreSQL message",
                ));
            }
            Ok(count) => *offset += count,
            Err(error) if error.kind() == io::ErrorKind::Interrupted => continue,
            Err(error) => return Err(error),
        }
    }
    Ok(())
}

fn connect_tcp(address: impl ToSocketAddrs, timeout: Duration) -> io::Result<TcpStream> {
    let started = Instant::now();
    let mut last_error = None;
    let mut resolved = false;

    for address in address.to_socket_addrs()? {
        resolved = true;
        let Some(remaining) = timeout.checked_sub(started.elapsed()) else {
            break;
        };
        if remaining.is_zero() {
            break;
        }
        match TcpStream::connect_timeout(&address, remaining) {
            Ok(stream) => return Ok(stream),
            Err(error) => last_error = Some(error),
        }
    }

    if let Some(error) = last_error {
        return Err(error);
    }
    if resolved {
        return Err(io::Error::new(
            io::ErrorKind::TimedOut,
            format!("database connection exceeded {timeout:?}"),
        ));
    }
    Err(io::Error::new(
        io::ErrorKind::InvalidInput,
        "database address resolved to no endpoints",
    ))
}

fn tls_stream(
    mut stream: TcpStream,
    address: &str,
    tls: &TlsConfig,
) -> Result<StreamOwned<ClientConnection, TcpStream>, Error> {
    stream.write_all(&8_u32.to_be_bytes())?;
    stream.write_all(&80_877_103_u32.to_be_bytes())?;
    stream.flush()?;
    let mut response = [0_u8; 1];
    stream.read_exact(&mut response)?;
    match response[0] {
        b'S' => {}
        b'N' => return Err(Error::Protocol("PostgreSQL server refused TLS".into())),
        other => {
            return Err(Error::Protocol(format!(
                "invalid PostgreSQL TLS negotiation response {other:#x}"
            )));
        }
    }

    let mut roots = RootCertStore::empty();
    let mut reader = io::BufReader::new(File::open(&tls.root_certificate)?);
    let certificates = rustls_pemfile::certs(&mut reader)
        .collect::<Result<Vec<_>, _>>()
        .map_err(|error| Error::Protocol(format!("invalid TLS root certificate: {error}")))?;
    if certificates.is_empty() {
        return Err(Error::Protocol(
            "TLS root certificate file contains no certificates".into(),
        ));
    }
    for certificate in certificates {
        roots
            .add(certificate)
            .map_err(|error| Error::Protocol(format!("invalid TLS trust anchor: {error}")))?;
    }
    let crypto = rustls::crypto::ring::default_provider();
    let config = ClientConfig::builder_with_provider(Arc::new(crypto))
        .with_safe_default_protocol_versions()
        .map_err(|error| Error::Protocol(format!("invalid TLS protocol configuration: {error}")))?
        .with_root_certificates(roots)
        .with_no_client_auth();
    let server_name = tls
        .server_name
        .clone()
        .unwrap_or_else(|| address_host(address).to_owned());
    let server_name = ServerName::try_from(server_name)
        .map_err(|error| Error::Protocol(format!("invalid TLS server name: {error}")))?;
    let connection = ClientConnection::new(Arc::new(config), server_name)
        .map_err(|error| Error::Protocol(format!("could not initialize TLS: {error}")))?;
    Ok(StreamOwned::new(connection, stream))
}

fn address_host(address: &str) -> &str {
    if let Some(address) = address.strip_prefix('[') {
        return address.split_once(']').map_or(address, |(host, _)| host);
    }
    address.rsplit_once(':').map_or(address, |(host, _)| host)
}

pub fn address_is_loopback(address: &str) -> bool {
    let host = address_host(address);
    host == "localhost" || host.parse::<IpAddr>().is_ok_and(|ip| ip.is_loopback())
}

fn sasl_mechanisms(body: &[u8]) -> Result<Vec<&str>, Error> {
    if body.last().copied() != Some(0) {
        return Err(Error::Protocol("unterminated SASL mechanism list".into()));
    }
    body[..body.len() - 1]
        .split(|byte| *byte == 0)
        .map(|mechanism| {
            std::str::from_utf8(mechanism)
                .map_err(|_| Error::Protocol("non-UTF-8 SASL mechanism".into()))
        })
        .collect()
}

fn parameter(buffer: &mut Vec<u8>, key: &str, value: &str) {
    buffer.extend(key.as_bytes());
    buffer.push(0);
    buffer.extend(value.as_bytes());
    buffer.push(0);
}

fn nul_terminated(value: &str) -> Vec<u8> {
    let mut bytes = value.as_bytes().to_vec();
    bytes.push(0);
    bytes
}

fn data_row(body: &[u8]) -> Result<Vec<Option<String>>, Error> {
    let count = read_u16(body, 0)? as usize;
    let mut position = 2;
    let mut row = Vec::with_capacity(count);
    for _ in 0..count {
        let length = read_i32(body, position)?;
        position += 4;
        if length == -1 {
            row.push(None);
            continue;
        }
        if length < 0 {
            return Err(Error::Protocol("invalid DataRow field length".into()));
        }
        let end = position
            .checked_add(length as usize)
            .ok_or_else(|| Error::Protocol("DataRow overflow".into()))?;
        let bytes = body
            .get(position..end)
            .ok_or_else(|| Error::Protocol("truncated DataRow".into()))?;
        row.push(Some(
            std::str::from_utf8(bytes)
                .map_err(|_| Error::Protocol("non-UTF-8 DataRow".into()))?
                .to_owned(),
        ));
        position = end;
    }
    if position != body.len() {
        return Err(Error::Protocol("trailing DataRow bytes".into()));
    }
    Ok(row)
}

fn error_sqlstate(body: &[u8]) -> Option<String> {
    let mut offset = 0;
    let mut state = None;
    loop {
        let tag = *body.get(offset)?;
        offset += 1;
        if tag == 0 {
            return if offset == body.len() { state } else { None };
        }
        let end = offset + body.get(offset..)?.iter().position(|b| *b == 0)?;
        if tag == b'C' {
            let value = &body[offset..end];
            if state.is_some()
                || value.len() != 5
                || !value
                    .iter()
                    .all(|b| b.is_ascii_uppercase() || b.is_ascii_digit())
            {
                return None;
            }
            state = Some(std::str::from_utf8(value).ok()?.to_owned());
        }
        offset = end + 1;
    }
}

fn error_message(body: &[u8]) -> String {
    let mut position = 0;
    let mut fields = Vec::new();
    while let Some(code) = body.get(position).copied() {
        position += 1;
        if code == 0 {
            break;
        }
        let Some(end) = body[position..].iter().position(|byte| *byte == 0) else {
            break;
        };
        let value = String::from_utf8_lossy(&body[position..position + end]);
        if matches!(code, b'S' | b'C' | b'M' | b'D') {
            fields.push(format!("{}={value}", code as char));
        }
        position += end + 1;
    }
    fields.join(" ")
}

fn read_u16(bytes: &[u8], offset: usize) -> Result<u16, Error> {
    Ok(u16::from_be_bytes(
        bytes
            .get(offset..offset + 2)
            .ok_or_else(|| Error::Protocol("truncated u16".into()))?
            .try_into()
            .unwrap(),
    ))
}

fn read_u32(bytes: &[u8], offset: usize) -> Result<u32, Error> {
    Ok(u32::from_be_bytes(
        bytes
            .get(offset..offset + 4)
            .ok_or_else(|| Error::Protocol("truncated u32".into()))?
            .try_into()
            .unwrap(),
    ))
}

fn read_i32(bytes: &[u8], offset: usize) -> Result<i32, Error> {
    Ok(i32::from_be_bytes(
        bytes
            .get(offset..offset + 4)
            .ok_or_else(|| Error::Protocol("truncated i32".into()))?
            .try_into()
            .unwrap(),
    ))
}

fn postgres_now_micros() -> i64 {
    const POSTGRES_EPOCH_UNIX_SECONDS: u64 = 946_684_800;
    let unix = std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .unwrap_or_default();
    let seconds = unix.as_secs().saturating_sub(POSTGRES_EPOCH_UNIX_SECONDS);
    i64::try_from(seconds)
        .unwrap_or(i64::MAX)
        .saturating_mul(1_000_000)
        .saturating_add(i64::from(unix.subsec_micros()))
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::net::SocketAddr;

    #[test]
    fn sqlstate_is_a_protocol_field_not_message_text() {
        assert_eq!(
            error_sqlstate(b"Mmessage C=40P01\0C23505\0SERROR\0\0"),
            Some("23505".into())
        );
        assert_eq!(
            error_sqlstate(b"C40P01\0Mlocalized message\0\0"),
            Some("40P01".into())
        );
        for body in [
            b"C40P01\0C23505\0\0".as_slice(),
            b"C40P01",
            b"C40P01\0\0trailing",
            b"Cbad\0\0",
        ] {
            assert_eq!(error_sqlstate(body), None);
        }
    }

    #[test]
    fn sqlstate_requires_ready_for_query_and_is_cleared_on_next_query() {
        use std::net::{TcpListener, TcpStream};
        fn send(stream: &mut TcpStream, tag: u8, body: &[u8]) {
            stream.write_all(&[tag]).unwrap();
            stream
                .write_all(&((body.len() + 4) as u32).to_be_bytes())
                .unwrap();
            stream.write_all(body).unwrap();
        }
        fn packet(stream: &mut TcpStream) {
            let mut size = [0; 4];
            stream.read_exact(&mut size).unwrap();
            let mut body = vec![0; u32::from_be_bytes(size) as usize - 4];
            stream.read_exact(&mut body).unwrap();
        }
        for synchronized in [false, true] {
            let listener = TcpListener::bind("127.0.0.1:0").unwrap();
            let address = listener.local_addr().unwrap();
            let server = std::thread::spawn(move || {
                let (mut stream, _) = listener.accept().unwrap();
                packet(&mut stream);
                send(&mut stream, b'R', &0u32.to_be_bytes());
                send(&mut stream, b'Z', b"I");
                let mut tag = [0];
                stream.read_exact(&mut tag).unwrap();
                assert_eq!(tag, [b'Q']);
                packet(&mut stream);
                send(&mut stream, b'E', b"SERROR\0C40P01\0Mdeadlock\0\0");
                if synchronized {
                    send(&mut stream, b'Z', b"E");
                    stream.read_exact(&mut tag).unwrap();
                    assert_eq!(tag, [b'Q']);
                    packet(&mut stream);
                    send(&mut stream, b'C', b"ROLLBACK\0");
                    send(&mut stream, b'Z', b"I");
                }
            });
            let mut client = Client::connect(address, "postgres", "fixture", false).unwrap();
            let error = client.simple_query("COMMIT").unwrap_err();
            if synchronized {
                assert!(matches!(error, Error::Server(_)));
                assert_eq!(client.last_query_sqlstate(), Some("40P01"));
                client.simple_query("ROLLBACK").unwrap();
                assert_eq!(client.last_query_sqlstate(), None);
            } else {
                assert!(matches!(error, Error::Io(_)));
                assert_eq!(client.last_query_sqlstate(), None);
            }
            server.join().unwrap();
        }
    }

    // Inject timeouts after every possible header/body boundary. The same
    // framing reader is used above both plain TCP and rustls transports.
    #[test]
    fn resumes_fragmented_messages_after_timeouts() {
        use std::collections::VecDeque;
        struct Chunks(VecDeque<io::Result<Vec<u8>>>);
        impl Read for Chunks {
            fn read(&mut self, buffer: &mut [u8]) -> io::Result<usize> {
                match self.0.pop_front().unwrap_or(Ok(Vec::new())) {
                    Err(error) => Err(error),
                    Ok(mut bytes) => {
                        let count = buffer.len().min(bytes.len());
                        buffer[..count].copy_from_slice(&bytes[..count]);
                        if count < bytes.len() {
                            self.0.push_front(Ok(bytes.split_off(count)));
                        }
                        Ok(count)
                    }
                }
            }
        }
        let frame = [b'd', 0, 0, 0, 7, b'a', b'b', b'c'];
        for boundary in 0..frame.len() {
            for kind in [io::ErrorKind::TimedOut, io::ErrorKind::WouldBlock] {
                let mut chunks = VecDeque::new();
                if boundary > 0 {
                    chunks.push_back(Ok(frame[..boundary].to_vec()));
                }
                chunks.push_back(Err(io::Error::from(kind)));
                chunks.push_back(Err(io::Error::from(kind)));
                chunks.push_back(Ok(frame[boundary..].to_vec()));
                chunks.push_back(Ok(vec![b'd', 0, 0, 0, 4]));
                let mut stream = Chunks(chunks);
                let mut reader = MessageReader::default();
                for _ in 0..2 {
                    assert!(
                        matches!(reader.read(&mut stream), Err(Error::Io(error)) if error.kind() == kind)
                    );
                }
                assert_eq!(reader.read(&mut stream).unwrap(), (b'd', b"abc".to_vec()));
                assert_eq!(reader.read(&mut stream).unwrap(), (b'd', Vec::new()));
            }
        }
    }

    #[test]
    fn truncated_or_oversized_frames_fail_closed() {
        for size in 0..8 {
            let bytes = [b'd', 0, 0, 0, 7, b'a', b'b', b'c'];
            let mut reader = MessageReader::default();
            assert!(
                matches!(reader.read(&mut &bytes[..size]), Err(Error::Io(error)) if error.kind() == io::ErrorKind::UnexpectedEof)
            );
        }
        for length in [0u32, 3, 64 * 1024 * 1024 + 1] {
            let mut header = vec![b'd'];
            header.extend(length.to_be_bytes());
            assert!(matches!(
                MessageReader::default().read(&mut header.as_slice()),
                Err(Error::Protocol(_))
            ));
        }
    }

    #[test]
    fn enforces_the_overall_connection_budget() {
        let address: SocketAddr = "192.0.2.1:5432".parse().unwrap();
        let error = connect_tcp(&[address][..], Duration::ZERO).unwrap_err();
        assert_eq!(error.kind(), io::ErrorKind::TimedOut);
    }

    #[test]
    fn rejects_an_address_with_no_resolved_endpoints() {
        let addresses: [SocketAddr; 0] = [];
        let error = connect_tcp(&addresses[..], Duration::from_secs(1)).unwrap_err();
        assert_eq!(error.kind(), io::ErrorKind::InvalidInput);
    }

    #[test]
    fn parses_postgresql_sasl_mechanism_lists() {
        assert_eq!(
            sasl_mechanisms(b"SCRAM-SHA-256-PLUS\0SCRAM-SHA-256\0").unwrap(),
            ["SCRAM-SHA-256-PLUS", "SCRAM-SHA-256"]
        );
    }

    #[test]
    fn rejects_unterminated_sasl_mechanism_lists() {
        assert!(sasl_mechanisms(b"SCRAM-SHA-256").is_err());
    }

    #[test]
    fn recognizes_only_loopback_database_addresses() {
        assert!(address_is_loopback("127.0.0.1:5432"));
        assert!(address_is_loopback("[::1]:5432"));
        assert!(address_is_loopback("localhost:5432"));
        assert!(!address_is_loopback("database.internal:5432"));
        assert!(!address_is_loopback("10.0.0.4:5432"));
    }
}
