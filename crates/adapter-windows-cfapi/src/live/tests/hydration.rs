use super::*;
use std::sync::atomic::AtomicBool;

struct HttpFixture {
    base_url: String,
    requests: Arc<Mutex<Vec<String>>>,
    stop: Arc<AtomicBool>,
    worker: Option<std::thread::JoinHandle<()>>,
}
impl Drop for HttpFixture {
    fn drop(&mut self) {
        self.stop.store(true, Ordering::SeqCst);
        self.worker.take().unwrap().join().unwrap();
    }
}
impl HttpFixture {
    fn new() -> Self {
        let listener = TcpListener::bind("127.0.0.1:0").unwrap();
        listener.set_nonblocking(true).unwrap();
        let base_url = format!("http://{}", listener.local_addr().unwrap());
        let requests = Arc::new(Mutex::new(Vec::new()));
        let stop = Arc::new(AtomicBool::new(false));
        let captured = requests.clone();
        let should_stop = stop.clone();
        let worker = std::thread::spawn(move || {
            while !should_stop.load(Ordering::SeqCst) {
                let (mut stream, _) = match listener.accept() {
                    Ok(stream) => stream,
                    Err(error) if error.kind() == std::io::ErrorKind::WouldBlock => {
                        std::thread::sleep(Duration::from_millis(2));
                        continue;
                    }
                    Err(error) => panic!("HTTP fixture: {error}"),
                };
                stream.set_nonblocking(false).unwrap();
                stream
                    .set_read_timeout(Some(Duration::from_secs(5)))
                    .unwrap();
                let mut request = Vec::new();
                while !request.windows(4).any(|bytes| bytes == b"\r\n\r\n") {
                    let mut chunk = [0; 4096];
                    let count = stream.read(&mut chunk).unwrap();
                    if count == 0 {
                        break;
                    }
                    request.extend_from_slice(&chunk[..count]);
                }
                let request = String::from_utf8(request).unwrap();
                let line = request.lines().next().unwrap();
                let payload = if line.contains("object_id=object-A") && line.contains("version=R2")
                {
                    b"A2222"
                } else if line.contains("object_id=object-B") && line.contains("version=R2") {
                    b"B2222"
                } else {
                    b"wrong"
                };
                let head = line.starts_with("HEAD ");
                captured.lock().unwrap().push(request);
                let response = if head {
                    "HTTP/1.1 200 OK\r\nContent-Length: 5\r\nAccept-Ranges: bytes\r\nETag: \"fixed\"\r\nConnection: close\r\n\r\n".to_owned()
                } else {
                    "HTTP/1.1 206 Partial Content\r\nContent-Length: 5\r\nContent-Range: bytes 0-4/5\r\nAccept-Ranges: bytes\r\nETag: \"fixed\"\r\nConnection: close\r\n\r\n".to_owned()
                };
                stream.write_all(response.as_bytes()).unwrap();
                if !head {
                    stream.write_all(payload).unwrap();
                }
            }
        });
        Self {
            base_url,
            requests,
            stop,
            worker: Some(worker),
        }
    }
    fn hydrator(&self) -> ServerNodeHydrator {
        ServerNodeHydrator::with_client(
            BerryKeepClient::from_direct_base_url(&self.base_url),
            std::env::temp_dir().join(format!(
                "berrykeep-hydration-binding-http-{}",
                uuid::Uuid::new_v4()
            )),
        )
    }
}

#[test]
fn full_hydration_pins_stable_object_and_exact_revision_on_head_and_get() {
    let fixture = HttpFixture::new();
    let hydrator = fixture.hydrator();
    let bytes = hydrator.hydrate("same-path", "object-A", "R2").unwrap();
    assert_eq!(bytes, b"A2222");
    let requests = fixture.requests.lock().unwrap();
    assert!(requests.iter().any(|request| request.starts_with("HEAD ")));
    assert!(requests.iter().any(|request| request.starts_with("GET ")));
    assert!(requests.iter().all(|request| {
        let line = request.lines().next().unwrap();
        line.contains("object_id=object-A") && line.contains("version=R2")
    }));
}

fn read(
    hydrator: &ServerNodeHydrator,
    id: &str,
    offset: u64,
    length: u64,
    cancel: bool,
) -> Result<Vec<u8>> {
    let mut bytes = Vec::new();
    hydrator.hydrate_range_to_writer(
        HydrationRequest {
            path: "same-path",
            object_id: id,
            remote_version: "R2",
            required_range: client_sdk::RequestedRange { offset, length },
            transfer_range: client_sdk::RequestedRange { offset, length },
        },
        &mut bytes,
        &mut |_| {},
        &|| cancel,
    )?;
    Ok(bytes)
}

#[test]
fn ranged_hydration_cache_never_shares_same_revision_across_object_ids() {
    let fixture = HttpFixture::new();
    let hydrator = fixture.hydrator();
    assert_eq!(read(&hydrator, "object-A", 1, 2, false).unwrap(), b"22");
    let initial = fixture.requests.lock().unwrap().len();
    assert_eq!(read(&hydrator, "object-A", 3, 1, false).unwrap(), b"2");
    assert_eq!(
        fixture.requests.lock().unwrap().len(),
        initial,
        "same binding chunk stays cached"
    );
    assert_eq!(read(&hydrator, "object-B", 0, 1, false).unwrap(), b"B");
    let requests = fixture.requests.lock().unwrap();
    assert!(requests.iter().any(|request| {
        request
            .lines()
            .next()
            .unwrap()
            .contains("object_id=object-B")
    }));
    assert!(
        requests
            .iter()
            .all(|request| request.lines().next().unwrap().contains("version=R2"))
    );
    assert!(
        requests
            .iter()
            .all(|request| request.lines().next().unwrap().contains("object_id="))
    );
}

#[test]
fn zero_ranges_and_pre_cancelled_hydration_issue_no_network_requests() {
    let fixture = HttpFixture::new();
    let hydrator = fixture.hydrator();
    assert!(read(&hydrator, "object-A", 0, 0, false).unwrap().is_empty());
    assert!(read(&hydrator, "object-A", 0, 1, true).is_err());
    assert!(fixture.requests.lock().unwrap().is_empty());
}
