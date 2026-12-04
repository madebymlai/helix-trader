//! A mock Databento historical API.
//!
//! Answers each call with Databento's captured answer for its dataset (`test_data/`), whatever
//! else the call asks, and records it, but a definition asked of one symbol captured on its own
//! (`SYMBOLS`), or of one day of it (`DATED`), and one asked from an instant a test names,
//! answered with none, and the first definition asks a test names, refused with an HTTP status.
//! Nautilus' client
//! answers XNAS.ITCH's three definition records with the last one, in round lots of 100.

use std::{
    collections::VecDeque,
    io::{BufRead, BufReader, Read, Write},
    net::{TcpListener, TcpStream},
    sync::{Arc, Mutex},
};

use nautilus_network::http::Url;

const DATASETS: [(&str, &[u8], &[u8]); 3] = [
    (
        "GLBX.MDP3",
        include_bytes!("test_data/dataset_range_glbx.json"),
        include_bytes!("test_data/definition_gcz6.dbn.zst"),
    ),
    (
        "OPRA.PILLAR",
        include_bytes!("test_data/dataset_range_opra.json"),
        include_bytes!("test_data/definition_aapl_call.dbn.zst"),
    ),
    (
        "XNAS.ITCH",
        include_bytes!("test_data/dataset_range_xnas.json"),
        include_bytes!("test_data/definition_nvda.dbn.zst"),
    ),
];

/// Definitions captured for the symbols asked, by dataset:
/// - OG's 3500 put of January 2027, asked by its raw symbol and, standing for its product's
///   options, by OG's parent symbol.
/// - OG3's 3700 call and put of 18 December 2026, Databento's answer for OG3's parent symbol
///   over 25 November 2026, trimmed to them (`test_data/`).
const SYMBOLS: [(&str, &str, &[u8]); 3] = [
    (
        "GLBX.MDP3",
        "OGF7 P3500",
        include_bytes!("test_data/definition_ogf7_p3500.dbn.zst"),
    ),
    (
        "GLBX.MDP3",
        "OG.OPT",
        include_bytes!("test_data/definition_ogf7_p3500.dbn.zst"),
    ),
    (
        "GLBX.MDP3",
        "OG3.OPT",
        include_bytes!("test_data/definition_og3z6_c3700_p3700.dbn.zst"),
    ),
];

/// The answers for OG's and OG3's parent symbols asked of 24 and 26 November 2026, and for OG3's
/// asked from the 25th to noon on the 26th, each by symbols, start and, if given, end:
/// - `SYMBOLS`' captures of the 25th moved by a day, each record's `ts_event` and `ts_recv` and the
///   metadata's start, end and symbol mappings' dates, built on 28 November 2026, as Databento
///   stamps each day's snapshot at that day's midnight.
/// - OG3's of the 26th with two strikes more, copies of its 3700 call's record under the numbers
///   and names its capture maps (`OG3Z6 C3725`, 42615887, and `OG3Z6 C3750`, 43084910): the 3725
///   call in the 26th's snapshot and the 3750 call listed at 15:00.
/// - OG3's from the 25th to noon on the 26th: the 25th's capture, its mappings and end stretched
///   over the 26th's morning, and the 3725 call of the 26th's snapshot.
const DATED: [(&str, &str, Option<&str>, &[u8]); 5] = [
    (
        "OG.OPT",
        "1795478400000000000",
        None,
        include_bytes!("test_data/definition_ogf7_p3500_20261124.dbn.zst"),
    ),
    (
        "OG.OPT",
        "1795651200000000000",
        None,
        include_bytes!("test_data/definition_ogf7_p3500_20261126.dbn.zst"),
    ),
    (
        "OG3.OPT",
        "1795478400000000000",
        None,
        include_bytes!("test_data/definition_og3z6_c3700_p3700_20261124.dbn.zst"),
    ),
    (
        "OG3.OPT",
        "1795651200000000000",
        None,
        include_bytes!("test_data/definition_og3z6_20261126.dbn.zst"),
    ),
    (
        "OG3.OPT",
        "1795564800000000000",
        Some("1795694400000000000"),
        include_bytes!("test_data/definition_og3z6_20261125_to_26_noon.dbn.zst"),
    ),
];

/// An answer of no definitions: the header and metadata of Databento's answer for OG3's parent
/// symbol over 25 November 2026 (`definition_og3z6_c3700_p3700.dbn.zst`), with no record, built
/// on 28 November 2026.
const NO_DEFINITIONS: &[u8] = include_bytes!("test_data/definition_og3_none.dbn.zst");

/// GLBX.MDP3's range as if asked at noon on 26 November 2026: `GLBX_RANGE_27_NOVEMBER` with each
/// end at 12:00 UTC on the 26th, built on 28 November 2026.
pub(crate) const GLBX_RANGE_26_NOVEMBER_NOON: &[u8] =
    include_bytes!("test_data/dataset_range_glbx_20261126_noon.json");

/// GLBX.MDP3's range as captured on 27 November 2026, ending at 16:40:34.34904 UTC.
pub(crate) const GLBX_RANGE_27_NOVEMBER: &[u8] =
    include_bytes!("test_data/dataset_range_glbx_20261127.json");

#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) struct DatabentoCall {
    pub(crate) path: String,
    pub(crate) params: Vec<(String, String)>,
}

impl DatabentoCall {
    pub(crate) fn param(&self, name: &str) -> Option<&str> {
        self.params
            .iter()
            .find(|(key, _)| key == name)
            .map(|(_, value)| value.as_str())
    }
}

#[derive(Debug)]
pub(crate) struct MockDatabento {
    url: String,
    calls: Arc<Mutex<Vec<DatabentoCall>>>,
}

impl MockDatabento {
    pub(crate) fn start() -> Self {
        Self::start_with_glbx_range(DATASETS[0].1)
    }

    /// Starts a mock answering GLBX.MDP3's range with `range`.
    pub(crate) fn start_with_glbx_range(range: &'static [u8]) -> Self {
        Self::start_defining_none_on(range, &[])
    }

    /// Starts a mock answering GLBX.MDP3's range with `range`, and a definition asked from any of
    /// the instants of `undefined`, in nanoseconds, with no definition, as a day of no session.
    pub(crate) fn start_defining_none_on(
        range: &'static [u8],
        undefined: &'static [&'static str],
    ) -> Self {
        Self::start_refusing_first(range, undefined, &[])
    }

    /// Starts a mock as `start_defining_none_on` does, but answering its first definition asks with
    /// the HTTP statuses of `refusals`, one each, as Databento's gateway answers a request it timed
    /// out (504).
    pub(crate) fn start_refusing_first(
        range: &'static [u8],
        undefined: &'static [&'static str],
        refusals: &[u16],
    ) -> Self {
        let refusals = Arc::new(Mutex::new(
            refusals.iter().copied().collect::<VecDeque<_>>(),
        ));
        let listener = TcpListener::bind("127.0.0.1:0").expect("a free port");
        let url = format!("http://{}/", listener.local_addr().expect("an address"));
        let calls: Arc<Mutex<Vec<DatabentoCall>>> = Arc::default();
        let log = Arc::clone(&calls);

        std::thread::spawn(move || {
            for stream in listener.incoming() {
                let Ok(stream) = stream else { return };
                let log = Arc::clone(&log);
                let refusals = Arc::clone(&refusals);
                std::thread::spawn(move || serve(stream, &log, range, undefined, &refusals));
            }
        });
        Self { url, calls }
    }

    pub(crate) fn url(&self) -> &str {
        &self.url
    }

    pub(crate) fn calls(&self) -> Vec<DatabentoCall> {
        self.calls.lock().expect("not poisoned").clone()
    }
}

fn serve(
    stream: TcpStream,
    log: &Mutex<Vec<DatabentoCall>>,
    glbx_range: &'static [u8],
    undefined: &[&str],
    refusals: &Mutex<VecDeque<u16>>,
) {
    let mut reader = BufReader::new(stream.try_clone().expect("a stream"));
    let mut writer = stream;
    let mut request_line = String::new();
    if reader.read_line(&mut request_line).unwrap_or(0) == 0 {
        return;
    }
    let mut length = 0;

    loop {
        let mut header = String::new();
        if reader.read_line(&mut header).unwrap_or(0) == 0 {
            return;
        }
        let header = header.trim_end();
        if header.is_empty() {
            break;
        }

        if let Some((name, value)) = header.split_once(':')
            && name.eq_ignore_ascii_case("content-length")
        {
            length = value.trim().parse().expect("a length");
        }
    }
    let mut body = vec![0; length];
    reader.read_exact(&mut body).expect("the body");
    let target = request_line.split_whitespace().nth(1).unwrap_or("/");
    let (path, query) = target.split_once('?').unwrap_or((target, ""));
    let params = [query.as_bytes(), &body]
        .into_iter()
        .flat_map(|encoded| {
            Url::parse(&format!(
                "http://databento/?{}",
                String::from_utf8_lossy(encoded)
            ))
            .expect("parameters")
            .query_pairs()
            .into_owned()
            .collect::<Vec<_>>()
        })
        .collect();
    let call = DatabentoCall {
        path: path.to_string(),
        params,
    };
    let dataset = DATASETS
        .iter()
        .find(|(dataset, ..)| call.param("dataset") == Some(dataset));
    let symbol = SYMBOLS.iter().find(|(dataset, symbols, _)| {
        call.param("dataset") == Some(dataset) && call.param("symbols") == Some(symbols)
    });
    let none = call
        .param("start")
        .is_some_and(|start| undefined.contains(&start));
    let dated = DATED.iter().find(|(symbols, start, end, _)| {
        call.param("symbols") == Some(symbols)
            && call.param("start") == Some(start)
            && end.is_none_or(|end| call.param("end") == Some(end))
    });

    if path.ends_with("timeseries.get_range")
        && let Some(status) = refusals.lock().expect("not poisoned").pop_front()
    {
        log.lock().expect("not poisoned").push(call);
        let body = format!("<html><head><title>{status}</title></head></html>");
        let head = format!(
            "HTTP/1.1 {status} Refused\r\nContent-Type: text/html\r\nContent-Length: {}\r\nConnection: close\r\n\r\n",
            body.len()
        );
        let _ = writer
            .write_all(head.as_bytes())
            .and_then(|()| writer.write_all(body.as_bytes()))
            .and_then(|()| writer.flush());
        return;
    }
    let (content_type, answer) = match (dataset, symbol) {
        (Some(_), _) if none && path.ends_with("timeseries.get_range") => {
            ("application/octet-stream", NO_DEFINITIONS)
        }
        (Some(_), _) if dated.is_some() && path.ends_with("timeseries.get_range") => (
            "application/octet-stream",
            dated.map(|(.., answer)| *answer).expect("a dated answer"),
        ),
        (Some(_), Some((.., definition))) if path.ends_with("timeseries.get_range") => {
            ("application/octet-stream", *definition)
        }
        (Some((dataset, range, _)), _) if path.ends_with("metadata.get_dataset_range") => (
            "application/json",
            if *dataset == "GLBX.MDP3" {
                glbx_range
            } else {
                *range
            },
        ),
        (Some((_, _, definition)), _) if path.ends_with("timeseries.get_range") => {
            ("application/octet-stream", *definition)
        }
        _ => ("text/plain", &b"no such call or dataset in the mock"[..]),
    };
    log.lock().expect("not poisoned").push(call);
    let head = format!(
        "HTTP/1.1 200 OK\r\nContent-Type: {content_type}\r\nContent-Length: {}\r\nConnection: close\r\n\r\n",
        answer.len()
    );
    let _ = writer
        .write_all(head.as_bytes())
        .and_then(|()| writer.write_all(answer))
        .and_then(|()| writer.flush());
}
