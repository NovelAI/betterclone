//! A small in-process S3 server for tests.
//!
//! It implements the handful of operations brclone uses, validates checksums the
//! way AWS documents (`x-amz-checksum-crc32` and `Content-MD5` on every upload, the
//! full-object CRC32 when a multipart upload is completed), and can be switched into
//! the behaviours of less careful stores, or told to corrupt things.
//!
//! It is a model of S3 written from the API documentation, not S3. It shows that
//! brclone does the right thing against a store that behaves as documented.

use std::collections::{BTreeMap, HashMap, HashSet};
use std::io::{BufRead, BufReader, Read, Write};
use std::net::{SocketAddr, TcpListener, TcpStream};
use std::sync::{Arc, Mutex};

/// Table-driven CRC-32, independent of the crate brclone itself uses.
pub fn crc32(data: &[u8]) -> u32 {
    static TABLE: std::sync::OnceLock<[u32; 256]> = std::sync::OnceLock::new();
    let table = TABLE.get_or_init(|| {
        let mut t = [0u32; 256];
        for (i, slot) in t.iter_mut().enumerate() {
            let mut c = i as u32;
            for _ in 0..8 {
                c = if c & 1 != 0 {
                    (c >> 1) ^ 0xedb8_8320
                } else {
                    c >> 1
                };
            }
            *slot = c;
        }
        t
    });
    let mut crc = 0xffff_ffffu32;
    for &b in data {
        crc = table[((crc ^ b as u32) & 0xff) as usize] ^ (crc >> 8);
    }
    !crc
}

fn md5(data: &[u8]) -> [u8; 16] {
    let mut m = brclone::md5::Md5::new();
    m.update(data);
    m.finish()
}

fn hex(bytes: &[u8]) -> String {
    bytes.iter().map(|b| format!("{b:02x}")).collect()
}

fn b64(bytes: &[u8]) -> String {
    use base64::Engine as _;
    base64::engine::general_purpose::STANDARD.encode(bytes)
}

fn unb64(s: &str) -> Option<Vec<u8>> {
    use base64::Engine as _;
    base64::engine::general_purpose::STANDARD.decode(s).ok()
}

#[derive(Clone, Copy, PartialEq, Eq, Debug)]
pub enum Mode {
    /// Checks every checksum it is given and refuses a mismatch, like AWS.
    Validating,
    /// Accepts any checksum and reports it back unchecked, like `rclone serve s3`.
    Echo,
    /// Does not know the additional-checksum headers and refuses them.
    Reject,
}

#[derive(Clone, Debug)]
pub struct Object {
    pub data: Vec<u8>,
    pub meta: BTreeMap<String, String>,
    /// The full-object CRC32 the store reports, if any.
    pub crc32: Option<u32>,
    pub etag: String,
    /// When the store wrote it, in seconds since the epoch.
    pub last_modified: i64,
}

struct Upload {
    key: String,
    meta: BTreeMap<String, String>,
    full_object: bool,
    parts: BTreeMap<i32, (Vec<u8>, String)>,
}

pub struct State {
    pub mode: Mode,
    /// Objects by `bucket/key`.
    pub objects: BTreeMap<String, Object>,
    uploads: HashMap<String, Upload>,
    next_upload: u64,
    /// Entries per listing page; small values exercise pagination.
    pub page_size: usize,
    /// Flip a bit of the body received for this key before checking it (damage in
    /// transit), this many times.
    pub corrupt_incoming: HashMap<String, u32>,
    /// Flip a bit of this key's data after it was accepted (a store that damages
    /// what it holds).
    pub corrupt_after_store: HashSet<String>,
    /// Flip a bit of the body sent for this key, this many times.
    pub corrupt_get: HashMap<String, u32>,
    /// Fail every upload of this part of this key.
    pub fail_part: HashMap<String, i32>,
    /// What happened, in order: `PUT key`, `PART key n`, `COMPLETE key`,
    /// `ABORT key`, `DELETE key`, `GET key`, `HEAD key`, `LIST prefix`.
    pub log: Vec<String>,
    /// The access key ids that requests were signed with.
    pub keys_seen: std::collections::BTreeSet<String>,
    /// The regions that requests were signed for.
    pub regions_seen: std::collections::BTreeSet<String>,
    /// Refuse every request that is not signed with this access key id, as a
    /// store does that the key does not belong to.
    pub only_key: Option<String>,
    /// The store's clock: the Last-Modified the next object written gets. It moves
    /// on a second with every write, so no two writes share a time.
    pub clock: i64,
}

impl State {
    pub fn object(&self, key: &str) -> &Object {
        self.objects
            .get(key)
            .unwrap_or_else(|| panic!("no object {key}; have {:?}", self.objects.keys()))
    }

    pub fn count(&self, prefix: &str) -> usize {
        self.log.iter().filter(|l| l.starts_with(prefix)).count()
    }

    /// Multipart uploads that were started and neither completed nor aborted.
    pub fn open_uploads(&self) -> usize {
        self.uploads.len()
    }

    fn tick(&mut self) -> i64 {
        self.clock += 1;
        self.clock
    }

    /// Put an object in place as another tool would have: no recorded CRC32, no
    /// brclone metadata, only the MD5 ETag.
    pub fn insert_foreign(&mut self, key: &str, data: &[u8]) {
        let last_modified = self.tick();
        self.objects.insert(
            key.to_string(),
            Object {
                data: data.to_vec(),
                meta: BTreeMap::new(),
                crc32: None,
                etag: hex(&md5(data)),
                last_modified,
            },
        );
    }

    /// Put an object in place with the full-object CRC32 a validating store records,
    /// and this user metadata (as brclone writes it, for one).
    pub fn insert_with_crc32(&mut self, key: &str, data: &[u8], meta: &[(&str, &str)]) {
        let last_modified = self.tick();
        self.objects.insert(
            key.to_string(),
            Object {
                data: data.to_vec(),
                meta: meta
                    .iter()
                    .map(|(k, v)| (k.to_string(), v.to_string()))
                    .collect(),
                crc32: Some(crc32(data)),
                etag: hex(&md5(data)),
                last_modified,
            },
        );
    }

    /// Put an object in place as another tool would have uploaded it in `parts`
    /// parts: no recorded CRC32, and an ETag (`<hex>-<parts>`) that is not the MD5
    /// of the content. Nothing about it says what its bytes should be but its size.
    pub fn insert_foreign_multipart(&mut self, key: &str, data: &[u8], parts: usize) {
        let mut part_md5s = Vec::new();
        for chunk in data.chunks(data.len().div_ceil(parts).max(1)) {
            part_md5s.extend_from_slice(&md5(chunk));
        }
        let last_modified = self.tick();
        self.objects.insert(
            key.to_string(),
            Object {
                data: data.to_vec(),
                meta: BTreeMap::new(),
                crc32: None,
                etag: format!("{}-{parts}", hex(&md5(&part_md5s))),
                last_modified,
            },
        );
    }
}

pub struct MockS3 {
    pub addr: SocketAddr,
    pub state: Arc<Mutex<State>>,
}

impl MockS3 {
    pub fn start(mode: Mode) -> MockS3 {
        let listener = TcpListener::bind("127.0.0.1:0").unwrap();
        let addr = listener.local_addr().unwrap();
        let state = Arc::new(Mutex::new(State {
            mode,
            objects: BTreeMap::new(),
            uploads: HashMap::new(),
            next_upload: 1,
            page_size: 1000,
            corrupt_incoming: HashMap::new(),
            corrupt_after_store: HashSet::new(),
            corrupt_get: HashMap::new(),
            fail_part: HashMap::new(),
            log: Vec::new(),
            keys_seen: Default::default(),
            regions_seen: Default::default(),
            only_key: None,
            // 2025-01-01T00:00:00Z
            clock: 1_735_689_600,
        }));
        let shared = state.clone();
        std::thread::spawn(move || {
            for conn in listener.incoming() {
                let Ok(conn) = conn else { break };
                let state = shared.clone();
                std::thread::spawn(move || {
                    let _ = serve_connection(conn, state);
                });
            }
        });
        MockS3 { addr, state }
    }

    pub fn endpoint(&self) -> String {
        format!("http://{}", self.addr)
    }

    pub fn lock(&self) -> std::sync::MutexGuard<'_, State> {
        self.state.lock().unwrap()
    }
}

struct Request {
    method: String,
    /// `bucket/key`, percent-decoded.
    path: String,
    query: HashMap<String, String>,
    headers: HashMap<String, String>,
    body: Vec<u8>,
}

struct Response {
    status: u16,
    headers: Vec<(String, String)>,
    body: Vec<u8>,
    /// The Content-Length to announce when it is not the body's (HEAD).
    length: Option<usize>,
}

impl Response {
    fn new(status: u16) -> Response {
        Response {
            status,
            headers: Vec::new(),
            body: Vec::new(),
            length: None,
        }
    }

    fn header(mut self, k: &str, v: impl Into<String>) -> Response {
        self.headers.push((k.to_string(), v.into()));
        self
    }

    fn xml(mut self, body: String) -> Response {
        self.headers
            .push(("Content-Type".into(), "application/xml".into()));
        self.body = body.into_bytes();
        self
    }

    fn error(status: u16, code: &str, message: &str) -> Response {
        Response::new(status).xml(format!(
            "<?xml version=\"1.0\" encoding=\"UTF-8\"?>\n<Error><Code>{code}</Code>\
             <Message>{}</Message><RequestId>mock</RequestId></Error>",
            xml_escape(message)
        ))
    }
}

fn percent_decode(s: &str) -> String {
    let b = s.as_bytes();
    let mut out = Vec::with_capacity(b.len());
    let mut i = 0;
    while i < b.len() {
        if b[i] == b'%' && i + 2 < b.len() {
            let pair = std::str::from_utf8(&b[i + 1..i + 3]).ok();
            if let Some(v) = pair.and_then(|p| u8::from_str_radix(p, 16).ok()) {
                out.push(v);
                i += 3;
                continue;
            }
        }
        out.push(b[i]);
        i += 1;
    }
    String::from_utf8_lossy(&out).into_owned()
}

fn xml_escape(s: &str) -> String {
    let mut out = String::with_capacity(s.len());
    for c in s.chars() {
        match c {
            '&' => out.push_str("&amp;"),
            '<' => out.push_str("&lt;"),
            '>' => out.push_str("&gt;"),
            '"' => out.push_str("&quot;"),
            c if (c as u32) < 0x20 => out.push_str(&format!("&#{};", c as u32)),
            c => out.push(c),
        }
    }
    out
}

fn read_request(r: &mut BufReader<TcpStream>) -> std::io::Result<Option<Request>> {
    let mut line = String::new();
    if r.read_line(&mut line)? == 0 {
        return Ok(None);
    }
    let mut parts = line.split_whitespace();
    let method = parts.next().unwrap_or("").to_string();
    let target = parts.next().unwrap_or("").to_string();
    let mut headers = HashMap::new();
    loop {
        let mut h = String::new();
        if r.read_line(&mut h)? == 0 {
            return Ok(None);
        }
        let h = h.trim_end();
        if h.is_empty() {
            break;
        }
        if let Some((k, v)) = h.split_once(':') {
            headers.insert(k.trim().to_ascii_lowercase(), v.trim().to_string());
        }
    }
    if headers
        .get("expect")
        .is_some_and(|v| v.eq_ignore_ascii_case("100-continue"))
    {
        r.get_mut().write_all(b"HTTP/1.1 100 Continue\r\n\r\n")?;
    }
    let len: usize = headers
        .get("content-length")
        .and_then(|v| v.parse().ok())
        .unwrap_or(0);
    let mut body = vec![0u8; len];
    r.read_exact(&mut body)?;

    let (raw_path, raw_query) = match target.split_once('?') {
        Some((p, q)) => (p, q),
        None => (target.as_str(), ""),
    };
    let mut query = HashMap::new();
    for pair in raw_query.split('&').filter(|p| !p.is_empty()) {
        let (k, v) = pair.split_once('=').unwrap_or((pair, ""));
        query.insert(percent_decode(k), percent_decode(v));
    }
    Ok(Some(Request {
        method,
        path: percent_decode(raw_path.trim_start_matches('/')),
        query,
        headers,
        body,
    }))
}

fn serve_connection(conn: TcpStream, state: Arc<Mutex<State>>) -> std::io::Result<()> {
    let mut out = conn.try_clone()?;
    let mut r = BufReader::new(conn);
    while let Some(req) = read_request(&mut r)? {
        let head = req.method == "HEAD";
        let chunked = req
            .headers
            .get("transfer-encoding")
            .is_some_and(|v| v.contains("chunked"));
        let resp = if chunked {
            Response::error(501, "NotImplemented", "chunked uploads are not modelled")
        } else {
            handle(&req, &mut state.lock().unwrap())
        };
        let reason = match resp.status {
            200 => "OK",
            204 => "No Content",
            400 => "Bad Request",
            404 => "Not Found",
            500 => "Internal Server Error",
            501 => "Not Implemented",
            _ => "Status",
        };
        let mut text = format!("HTTP/1.1 {} {reason}\r\n", resp.status);
        for (k, v) in &resp.headers {
            text.push_str(&format!("{k}: {v}\r\n"));
        }
        text.push_str(&format!(
            "Content-Length: {}\r\nx-amz-request-id: mock\r\n\r\n",
            resp.length.unwrap_or(resp.body.len())
        ));
        out.write_all(text.as_bytes())?;
        if !head {
            out.write_all(&resp.body)?;
        }
        out.flush()?;
    }
    Ok(())
}

fn user_meta(req: &Request) -> BTreeMap<String, String> {
    req.headers
        .iter()
        .filter_map(|(k, v)| {
            k.strip_prefix("x-amz-meta-")
                .map(|name| (name.to_string(), v.clone()))
        })
        .collect()
}

fn has_checksum_headers(req: &Request) -> bool {
    req.headers
        .keys()
        .any(|k| k.starts_with("x-amz-checksum-") || k == "x-amz-sdk-checksum-algorithm")
}

/// Apply the store's checksum policy to an uploaded body. Returns the CRC32 the
/// store will report for it, or the error response.
fn check_body(st: &State, req: &Request, body: &[u8]) -> Result<Option<u32>, Response> {
    if let Some(given) = req.headers.get("content-md5")
        && unb64(given).as_deref() != Some(&md5(body)[..])
    {
        return Err(Response::error(
            400,
            "BadDigest",
            "The Content-MD5 you specified did not match what we received.",
        ));
    }
    let given = req.headers.get("x-amz-checksum-crc32");
    match st.mode {
        Mode::Reject => {
            if has_checksum_headers(req) {
                return Err(Response::error(
                    400,
                    "InvalidArgument",
                    "Unsupported header x-amz-checksum-crc32",
                ));
            }
            Ok(None)
        }
        Mode::Echo => Ok(given
            .and_then(|g| unb64(g))
            .and_then(|raw| <[u8; 4]>::try_from(raw).ok())
            .map(u32::from_be_bytes)),
        Mode::Validating => match given {
            None => Ok(None),
            Some(g) => {
                let actual = crc32(body);
                if unb64(g).as_deref() != Some(&actual.to_be_bytes()[..]) {
                    return Err(Response::error(
                        400,
                        "BadDigest",
                        "The CRC32 you specified did not match the calculated checksum.",
                    ));
                }
                Ok(Some(actual))
            }
        },
    }
}

fn flip(data: &mut [u8]) {
    if !data.is_empty() {
        let mid = data.len() / 2;
        data[mid] ^= 0x04;
    }
}

fn take(map: &mut HashMap<String, u32>, key: &str) -> bool {
    match map.get_mut(key) {
        Some(n) if *n > 0 => {
            *n -= 1;
            true
        }
        _ => false,
    }
}

/// Year, month, day, hour, minute, second and weekday (0 is Sunday) of a time in
/// seconds since the epoch, UTC. The date part is Howard Hinnant's
/// `civil_from_days`.
fn civil(secs: i64) -> (i64, u32, u32, u32, u32, u32, usize) {
    let days = secs.div_euclid(86_400);
    let rem = secs.rem_euclid(86_400) as u32;
    let z = days + 719_468;
    let era = z.div_euclid(146_097);
    let doe = z.rem_euclid(146_097);
    let yoe = (doe - doe / 1460 + doe / 36_524 - doe / 146_096) / 365;
    let doy = doe - (365 * yoe + yoe / 4 - yoe / 100);
    let mp = (5 * doy + 2) / 153;
    let day = (doy - (153 * mp + 2) / 5 + 1) as u32;
    let month = if mp < 10 { mp + 3 } else { mp - 9 } as u32;
    let year = yoe + era * 400 + i64::from(month <= 2);
    // 1970-01-01 was a Thursday.
    let weekday = (days + 4).rem_euclid(7) as usize;
    (
        year,
        month,
        day,
        rem / 3600,
        rem / 60 % 60,
        rem % 60,
        weekday,
    )
}

/// `Wed, 01 Jan 2025 00:00:00 GMT`, as in a Last-Modified header.
pub fn http_date(secs: i64) -> String {
    const DAYS: [&str; 7] = ["Sun", "Mon", "Tue", "Wed", "Thu", "Fri", "Sat"];
    const MONTHS: [&str; 12] = [
        "Jan", "Feb", "Mar", "Apr", "May", "Jun", "Jul", "Aug", "Sep", "Oct", "Nov", "Dec",
    ];
    let (y, mo, d, h, mi, s, wd) = civil(secs);
    format!(
        "{}, {d:02} {} {y} {h:02}:{mi:02}:{s:02} GMT",
        DAYS[wd],
        MONTHS[mo as usize - 1]
    )
}

/// `2025-01-01T00:00:00.000Z`, as in a listing.
pub fn iso_date(secs: i64) -> String {
    let (y, mo, d, h, mi, s, _) = civil(secs);
    format!("{y}-{mo:02}-{d:02}T{h:02}:{mi:02}:{s:02}.000Z")
}

/// The access key id and the region a request was signed with: the first two parts
/// of `Credential=<key>/<date>/<region>/s3/aws4_request` in its Authorization header.
fn signed_with(req: &Request) -> Option<(String, String)> {
    let auth = req.headers.get("authorization")?;
    let scope = auth.split("Credential=").nth(1)?.split(',').next()?;
    let mut parts = scope.split('/');
    let key = parts.next()?.to_string();
    let region = parts.nth(1)?.to_string();
    Some((key, region))
}

fn handle(req: &Request, st: &mut State) -> Response {
    let signer = signed_with(req);
    if let Some((key, region)) = &signer {
        st.keys_seen.insert(key.clone());
        st.regions_seen.insert(region.clone());
    }
    if let Some(only) = &st.only_key
        && signer.as_ref().map(|(k, _)| k) != Some(only)
    {
        return Response::error(403, "InvalidAccessKeyId", "this key is not this store's");
    }
    let (bucket, key) = match req.path.split_once('/') {
        Some((b, k)) => (b.to_string(), k.to_string()),
        None => (req.path.clone(), String::new()),
    };
    let full = format!("{bucket}/{key}");
    match req.method.as_str() {
        "GET" if key.is_empty() && req.query.contains_key("list-type") => list(req, st, &bucket),
        "PUT" if req.query.contains_key("uploadId") => upload_part(req, st, &full),
        "PUT" => put_object(req, st, &full),
        "POST" if req.query.contains_key("uploads") => create_upload(req, st, &full),
        "POST" if req.query.contains_key("uploadId") => complete_upload(req, st, &full),
        "DELETE" if req.query.contains_key("uploadId") => {
            st.log.push(format!("ABORT {full}"));
            st.uploads.remove(&req.query["uploadId"]);
            Response::new(204)
        }
        "DELETE" => {
            st.log.push(format!("DELETE {full}"));
            st.objects.remove(&full);
            Response::new(204)
        }
        "GET" | "HEAD" => get_object(req, st, &full),
        _ => Response::error(400, "InvalidRequest", "not modelled"),
    }
}

fn put_object(req: &Request, st: &mut State, full: &str) -> Response {
    st.log.push(format!("PUT {full}"));
    let mut body = req.body.clone();
    if take(&mut st.corrupt_incoming, full) {
        flip(&mut body);
    }
    let crc = match check_body(st, req, &body) {
        Ok(c) => c,
        Err(resp) => return resp,
    };
    let etag = hex(&md5(&body));
    if st.corrupt_after_store.contains(full) {
        flip(&mut body);
    }
    let last_modified = st.tick();
    st.objects.insert(
        full.to_string(),
        Object {
            data: body,
            meta: user_meta(req),
            crc32: crc,
            etag: etag.clone(),
            last_modified,
        },
    );
    Response::new(200).header("ETag", format!("\"{etag}\""))
}

fn create_upload(req: &Request, st: &mut State, full: &str) -> Response {
    if st.mode == Mode::Reject && has_checksum_headers(req) {
        return Response::error(
            400,
            "InvalidArgument",
            "Unsupported header x-amz-checksum-algorithm",
        );
    }
    let id = format!("upload-{}", st.next_upload);
    st.next_upload += 1;
    st.log.push(format!("CREATE {full}"));
    st.uploads.insert(
        id.clone(),
        Upload {
            key: full.to_string(),
            meta: user_meta(req),
            full_object: req
                .headers
                .get("x-amz-checksum-type")
                .is_some_and(|v| v == "FULL_OBJECT"),
            parts: BTreeMap::new(),
        },
    );
    Response::new(200).xml(format!(
        "<?xml version=\"1.0\" encoding=\"UTF-8\"?>\n<InitiateMultipartUploadResult>\
         <Bucket>b</Bucket><Key>{}</Key><UploadId>{id}</UploadId></InitiateMultipartUploadResult>",
        xml_escape(full)
    ))
}

fn upload_part(req: &Request, st: &mut State, full: &str) -> Response {
    let number: i32 = req
        .query
        .get("partNumber")
        .and_then(|v| v.parse().ok())
        .unwrap_or(0);
    st.log.push(format!("PART {full} {number}"));
    if st.fail_part.get(full) == Some(&number) {
        return Response::error(500, "InternalError", "injected part failure");
    }
    let mut body = req.body.clone();
    if take(&mut st.corrupt_incoming, full) {
        flip(&mut body);
    }
    if let Err(resp) = check_body(st, req, &body) {
        return resp;
    }
    let etag = hex(&md5(&body));
    let id = &req.query["uploadId"];
    let Some(up) = st.uploads.get_mut(id) else {
        return Response::error(404, "NoSuchUpload", "no such upload");
    };
    up.parts.insert(number, (body, etag.clone()));
    Response::new(200).header("ETag", format!("\"{etag}\""))
}

/// Pull every `<tag>value</tag>` out of a flat XML document, in order.
fn xml_values<'a>(xml: &'a str, tag: &str) -> Vec<&'a str> {
    let open = format!("<{tag}>");
    let close = format!("</{tag}>");
    let mut out = Vec::new();
    let mut rest = xml;
    while let Some(start) = rest.find(&open) {
        let after = &rest[start + open.len()..];
        let Some(end) = after.find(&close) else { break };
        out.push(&after[..end]);
        rest = &after[end + close.len()..];
    }
    out
}

fn complete_upload(req: &Request, st: &mut State, full: &str) -> Response {
    st.log.push(format!("COMPLETE {full}"));
    let id = req.query["uploadId"].clone();
    let Some(up) = st.uploads.get(&id) else {
        return Response::error(404, "NoSuchUpload", "no such upload");
    };
    let xml = String::from_utf8_lossy(&req.body).into_owned();
    let numbers = xml_values(&xml, "PartNumber");
    let etags = xml_values(&xml, "ETag");
    if numbers.is_empty() || numbers.len() != etags.len() {
        return Response::error(400, "MalformedXML", "bad part list");
    }
    let mut data = Vec::new();
    let mut part_md5s = Vec::new();
    let mut last = 0;
    for (n, etag) in numbers.iter().zip(&etags) {
        let n: i32 = n.parse().unwrap_or(-1);
        if n <= last {
            return Response::error(400, "InvalidPartOrder", "parts out of order");
        }
        last = n;
        let Some((body, have)) = up.parts.get(&n) else {
            return Response::error(400, "InvalidPart", "part was never uploaded");
        };
        let etag = etag.replace("&quot;", "").replace('"', "");
        if &etag != have {
            return Response::error(400, "InvalidPart", "part ETag does not match");
        }
        data.extend_from_slice(body);
        part_md5s.extend_from_slice(&md5(body));
    }
    if let Some(size) = req.headers.get("x-amz-mp-object-size")
        && size.parse::<usize>().ok() != Some(data.len())
    {
        return Response::error(
            400,
            "InvalidRequest",
            "object size does not match the parts",
        );
    }
    let mut crc = None;
    if let Some(given) = req.headers.get("x-amz-checksum-crc32") {
        match st.mode {
            Mode::Validating => {
                let actual = crc32(&data);
                if unb64(given).as_deref() != Some(&actual.to_be_bytes()[..]) {
                    return Response::error(
                        400,
                        "BadDigest",
                        "The CRC32 you specified did not match the calculated checksum.",
                    );
                }
                if up.full_object {
                    crc = Some(actual);
                }
            }
            Mode::Echo => {
                crc = unb64(given)
                    .and_then(|raw| <[u8; 4]>::try_from(raw).ok())
                    .map(u32::from_be_bytes);
            }
            Mode::Reject => {
                return Response::error(
                    400,
                    "InvalidArgument",
                    "Unsupported header x-amz-checksum-crc32",
                );
            }
        }
    }
    let etag = format!("{}-{}", hex(&md5(&part_md5s)), numbers.len());
    let up = st.uploads.remove(&id).unwrap();
    if st.corrupt_after_store.contains(full) {
        flip(&mut data);
    }
    let last_modified = st.tick();
    st.objects.insert(
        up.key,
        Object {
            data,
            meta: up.meta,
            crc32: crc,
            etag: etag.clone(),
            last_modified,
        },
    );
    Response::new(200).xml(format!(
        "<?xml version=\"1.0\" encoding=\"UTF-8\"?>\n<CompleteMultipartUploadResult>\
         <Bucket>b</Bucket><Key>{}</Key><ETag>&quot;{etag}&quot;</ETag></CompleteMultipartUploadResult>",
        xml_escape(full)
    ))
}

fn get_object(req: &Request, st: &mut State, full: &str) -> Response {
    let head = req.method == "HEAD";
    st.log.push(format!("{} {full}", req.method));
    let Some(obj) = st.objects.get(full).cloned() else {
        return Response::error(404, "NoSuchKey", "The specified key does not exist.");
    };
    let mut resp = Response::new(200)
        .header("ETag", format!("\"{}\"", obj.etag))
        .header("Last-Modified", http_date(obj.last_modified))
        .header("Content-Type", "binary/octet-stream");
    for (k, v) in &obj.meta {
        resp = resp.header(&format!("x-amz-meta-{k}"), v.clone());
    }
    let wants_checksum = req
        .headers
        .get("x-amz-checksum-mode")
        .is_some_and(|v| v.eq_ignore_ascii_case("ENABLED"));
    if let (true, Some(crc)) = (wants_checksum, obj.crc32) {
        resp = resp
            .header("x-amz-checksum-crc32", b64(&crc.to_be_bytes()))
            .header("x-amz-checksum-type", "FULL_OBJECT");
    }
    if head {
        resp.length = Some(obj.data.len());
        return resp;
    }
    let mut body = obj.data;
    if take(&mut st.corrupt_get, full) {
        flip(&mut body);
    }
    resp.body = body;
    resp
}

fn list(req: &Request, st: &mut State, bucket: &str) -> Response {
    let prefix = req.query.get("prefix").cloned().unwrap_or_default();
    let delimiter = req.query.get("delimiter").cloned().unwrap_or_default();
    st.log.push(format!("LIST {prefix}"));
    let after = req
        .query
        .get("continuation-token")
        .map(|t| String::from_utf8(unb64(t).unwrap_or_default()).unwrap_or_default());
    let max_keys: usize = req
        .query
        .get("max-keys")
        .and_then(|v| v.parse().ok())
        .unwrap_or(1000)
        .min(st.page_size);

    // Items in key order: (sort key, is common prefix, size, etag, last modified).
    let mut items: Vec<(String, bool, usize, String, i64)> = Vec::new();
    let mut seen_prefixes = HashSet::new();
    let bucket_prefix = format!("{bucket}/");
    for (full, obj) in &st.objects {
        let Some(key) = full.strip_prefix(&bucket_prefix) else {
            continue;
        };
        let Some(rest) = key.strip_prefix(prefix.as_str()) else {
            continue;
        };
        if !delimiter.is_empty()
            && let Some(pos) = rest.find(delimiter.as_str())
        {
            let common = format!("{prefix}{}", &rest[..pos + delimiter.len()]);
            if seen_prefixes.insert(common.clone()) {
                items.push((common, true, 0, String::new(), 0));
            }
            continue;
        }
        items.push((
            key.to_string(),
            false,
            obj.data.len(),
            obj.etag.clone(),
            obj.last_modified,
        ));
    }
    items.sort();
    if let Some(after) = &after {
        items.retain(|i| i.0.as_str() > after.as_str());
    }
    let truncated = items.len() > max_keys;
    items.truncate(max_keys);

    let mut xml = format!(
        "<?xml version=\"1.0\" encoding=\"UTF-8\"?>\n\
         <ListBucketResult xmlns=\"http://s3.amazonaws.com/doc/2006-03-01/\">\
         <Name>{bucket}</Name><Prefix>{}</Prefix><Delimiter>{}</Delimiter>\
         <KeyCount>{}</KeyCount><MaxKeys>{max_keys}</MaxKeys><IsTruncated>{truncated}</IsTruncated>",
        xml_escape(&prefix),
        xml_escape(&delimiter),
        items.len()
    );
    if truncated && let Some(last) = items.last() {
        xml.push_str(&format!(
            "<NextContinuationToken>{}</NextContinuationToken>",
            b64(last.0.as_bytes())
        ));
    }
    for (key, is_prefix, size, etag, last_modified) in &items {
        if *is_prefix {
            xml.push_str(&format!(
                "<CommonPrefixes><Prefix>{}</Prefix></CommonPrefixes>",
                xml_escape(key)
            ));
        } else {
            xml.push_str(&format!(
                "<Contents><Key>{}</Key><LastModified>{}</LastModified>\
                 <ETag>&quot;{etag}&quot;</ETag><Size>{size}</Size>\
                 <StorageClass>STANDARD</StorageClass></Contents>",
                xml_escape(key),
                iso_date(*last_modified)
            ));
        }
    }
    xml.push_str("</ListBucketResult>");
    Response::new(200).xml(xml)
}
