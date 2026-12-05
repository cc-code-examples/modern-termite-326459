#![allow(unused_imports)]
use std::collections::{HashMap, VecDeque};
use std::io::{BufRead, BufReader, Write};
use std::net::{TcpListener, TcpStream};
use std::sync::{mpsc, Arc, Mutex};
use std::thread;
use std::time::{Duration, Instant, SystemTime, UNIX_EPOCH};

type Waiters = Arc<Mutex<HashMap<String, VecDeque<mpsc::Sender<(String, String)>>>>>;

struct StreamEntry {
    id: String,
    fields: Vec<(String, String)>,
}

enum Value {
    String(String),
    List(Vec<String>),
    Stream(Vec<StreamEntry>),
}

struct Entry {
    value: Value,
    expires_at: Option<Instant>,
}

fn main() {
    let listener = TcpListener::bind("127.0.0.1:6379").unwrap();
    let store: Arc<Mutex<HashMap<String, Entry>>> = Arc::new(Mutex::new(HashMap::new()));
    let waiters: Waiters = Arc::new(Mutex::new(HashMap::new()));

    for stream in listener.incoming() {
        match stream {
            Ok(stream) => {
                let store = Arc::clone(&store);
                let waiters = Arc::clone(&waiters);
                thread::spawn(move || handle_client(stream, store, waiters));
            }
            Err(e) => {
                println!("error: {}", e);
            }
        }
    }
}

fn read_line(reader: &mut BufReader<&mut TcpStream>) -> Option<String> {
    let mut line = String::new();
    match reader.read_line(&mut line) {
        Ok(0) => None,
        Ok(_) => Some(line.trim_end_matches("\r\n").to_string()),
        Err(_) => None,
    }
}

fn parse_command(reader: &mut BufReader<&mut TcpStream>) -> Option<Vec<String>> {
    let line = read_line(reader)?;
    if !line.starts_with('*') {
        return None;
    }
    let count: usize = line[1..].parse().ok()?;
    let mut args = Vec::with_capacity(count);
    for _ in 0..count {
        let bulk_len_line = read_line(reader)?;
        if !bulk_len_line.starts_with('$') {
            return None;
        }
        let arg = read_line(reader)?;
        args.push(arg);
    }
    Some(args)
}

fn notify_waiters(key: &str, list: &mut Vec<String>, waiters: &Waiters) {
    let mut waiters_guard = waiters.lock().unwrap();
    if let Some(waiter_queue) = waiters_guard.get_mut(key) {
        while !waiter_queue.is_empty() && !list.is_empty() {
            if let Some(tx) = waiter_queue.pop_front() {
                let elem = list.remove(0);
                let _ = tx.send((key.to_string(), elem));
            }
        }
        if waiter_queue.is_empty() {
            waiters_guard.remove(key);
        }
    }
}

fn handle_client(mut stream: TcpStream, store: Arc<Mutex<HashMap<String, Entry>>>, waiters: Waiters) {
    let mut reader = BufReader::new(&mut stream);
    loop {
        let args = match parse_command(&mut reader) {
            Some(args) => args,
            None => break,
        };
        if args.is_empty() {
            continue;
        }
        let command = args[0].to_uppercase();
        let response = match command.as_str() {
            "PING" => "+PONG\r\n".to_string(),
            "ECHO" => {
                let msg = &args[1];
                format!("${}\r\n{}\r\n", msg.len(), msg)
            }
            "SET" => {
                let key = args[1].clone();
                let value = args[2].clone();
                let mut expires_at = None;
                let mut i = 3;
                while i < args.len() {
                    match args[i].to_uppercase().as_str() {
                        "PX" => {
                            let ms: u64 = args[i + 1].parse().unwrap();
                            expires_at = Some(Instant::now() + Duration::from_millis(ms));
                            i += 2;
                        }
                        "EX" => {
                            let secs: u64 = args[i + 1].parse().unwrap();
                            expires_at = Some(Instant::now() + Duration::from_secs(secs));
                            i += 2;
                        }
                        _ => i += 1,
                    }
                }
                store.lock().unwrap().insert(key, Entry { value: Value::String(value), expires_at });
                "+OK\r\n".to_string()
            }
            "GET" => {
                let key = &args[1];
                let mut store = store.lock().unwrap();
                let expired = store.get(key).is_some_and(|e| {
                    e.expires_at.is_some_and(|exp| Instant::now() > exp)
                });
                if expired {
                    store.remove(key);
                }
                match store.get(key) {
                    Some(Entry { value: Value::String(s), .. }) => {
                        format!("${}\r\n{}\r\n", s.len(), s)
                    }
                    _ => "$-1\r\n".to_string(),
                }
            }
            "RPUSH" => {
                let key = args[1].clone();
                let elements = &args[2..];
                let mut store = store.lock().unwrap();
                let entry = store.entry(key.clone()).or_insert_with(|| Entry {
                    value: Value::List(Vec::new()),
                    expires_at: None,
                });
                if let Value::List(ref mut list) = entry.value {
                    list.extend(elements.iter().cloned());
                    let len = list.len();
                    notify_waiters(&key, list, &waiters);
                    format!(":{}\r\n", len)
                } else {
                    "-WRONGTYPE Operation against a key holding the wrong kind of value\r\n".to_string()
                }
            }
            "LPUSH" => {
                let key = args[1].clone();
                let elements = &args[2..];
                let mut store = store.lock().unwrap();
                let entry = store.entry(key.clone()).or_insert_with(|| Entry {
                    value: Value::List(Vec::new()),
                    expires_at: None,
                });
                if let Value::List(ref mut list) = entry.value {
                    for elem in elements {
                        list.insert(0, elem.clone());
                    }
                    let len = list.len();
                    notify_waiters(&key, list, &waiters);
                    format!(":{}\r\n", len)
                } else {
                    "-WRONGTYPE Operation against a key holding the wrong kind of value\r\n".to_string()
                }
            }
            "LPOP" => {
                let key = &args[1];
                let count = args.get(2).map(|s| s.parse::<usize>().unwrap());
                let mut store = store.lock().unwrap();
                match store.get_mut(key) {
                    Some(Entry { value: Value::List(list), .. }) if !list.is_empty() => {
                        match count {
                            None => {
                                let elem = list.remove(0);
                                format!("${}\r\n{}\r\n", elem.len(), elem)
                            }
                            Some(n) => {
                                let n = n.min(list.len());
                                let removed: Vec<String> = list.drain(..n).collect();
                                let mut resp = format!("*{}\r\n", removed.len());
                                for item in &removed {
                                    resp.push_str(&format!("${}\r\n{}\r\n", item.len(), item));
                                }
                                resp
                            }
                        }
                    }
                    _ => "$-1\r\n".to_string(),
                }
            }
            "BLPOP" => {
                let key = args[1].clone();
                let timeout_secs: f64 = args.last().unwrap().parse().unwrap_or(0.0);
                let mut store_guard = store.lock().unwrap();
                let has_elements = matches!(
                    store_guard.get(&key),
                    Some(Entry { value: Value::List(list), .. }) if !list.is_empty()
                );
                if has_elements {
                    if let Some(Entry { value: Value::List(list), .. }) = store_guard.get_mut(&key) {
                        let elem = list.remove(0);
                        format!("*2\r\n${}\r\n{}\r\n${}\r\n{}\r\n", key.len(), key, elem.len(), elem)
                    } else {
                        unreachable!()
                    }
                } else {
                    let (tx, rx) = mpsc::channel();
                    waiters.lock().unwrap()
                        .entry(key.clone())
                        .or_insert_with(VecDeque::new)
                        .push_back(tx);
                    drop(store_guard);
                    let result = if timeout_secs > 0.0 {
                        let dur = Duration::from_secs_f64(timeout_secs);
                        rx.recv_timeout(dur).ok()
                    } else {
                        rx.recv().ok()
                    };
                    match result {
                        Some((k, v)) => {
                            format!("*2\r\n${}\r\n{}\r\n${}\r\n{}\r\n", k.len(), k, v.len(), v)
                        }
                        None => "*-1\r\n".to_string(),
                    }
                }
            }
            "LLEN" => {
                let key = &args[1];
                let store = store.lock().unwrap();
                match store.get(key) {
                    Some(Entry { value: Value::List(list), .. }) => {
                        format!(":{}\r\n", list.len())
                    }
                    Some(_) => "-WRONGTYPE Operation against a key holding the wrong kind of value\r\n".to_string(),
                    None => ":0\r\n".to_string(),
                }
            }
            "LRANGE" => {
                let key = &args[1];
                let raw_start: i64 = args[2].parse().unwrap();
                let raw_stop: i64 = args[3].parse().unwrap();
                let store = store.lock().unwrap();
                match store.get(key) {
                    Some(Entry { value: Value::List(list), .. }) => {
                        let len = list.len() as i64;
                        let start = if raw_start < 0 { (len + raw_start).max(0) } else { raw_start } as usize;
                        let stop = if raw_stop < 0 { (len + raw_stop).max(0) } else { raw_stop } as usize;
                        if start >= list.len() || start > stop {
                            "*0\r\n".to_string()
                        } else {
                            let end = (stop + 1).min(list.len());
                            let slice = &list[start..end];
                            let mut resp = format!("*{}\r\n", slice.len());
                            for item in slice {
                                resp.push_str(&format!("${}\r\n{}\r\n", item.len(), item));
                            }
                            resp
                        }
                    }
                    _ => "*0\r\n".to_string(),
                }
            }
            "TYPE" => {
                let key = &args[1];
                let store = store.lock().unwrap();
                match store.get(key) {
                    Some(Entry { value: Value::String(_), .. }) => "+string\r\n".to_string(),
                    Some(Entry { value: Value::List(_), .. }) => "+list\r\n".to_string(),
                    Some(Entry { value: Value::Stream(_), .. }) => "+stream\r\n".to_string(),
                    None => "+none\r\n".to_string(),
                }
            }
            "XADD" => {
                let key = args[1].clone();
                let id = args[2].clone();
                let mut fields = Vec::new();
                let mut i = 3;
                while i + 1 < args.len() {
                    fields.push((args[i].clone(), args[i + 1].clone()));
                    i += 2;
                }
                let full_auto = id == "*";
                let (ms, auto_seq, explicit_seq) = if full_auto {
                    let now = SystemTime::now().duration_since(UNIX_EPOCH).unwrap().as_millis() as u64;
                    (now, true, None)
                } else {
                    let parts: Vec<&str> = id.split('-').collect();
                    let a = parts[1] == "*";
                    let e = if a { None } else { Some(parts[1].parse::<u64>().unwrap()) };
                    (parts[0].parse().unwrap(), a, e)
                };
                let mut store = store.lock().unwrap();
                let e = store.entry(key).or_insert_with(|| Entry {
                    value: Value::Stream(Vec::new()),
                    expires_at: None,
                });
                if let Value::Stream(ref mut entries) = e.value {
                    let last_ms_seq = entries.last().map(|last| {
                        let lp: Vec<&str> = last.id.split('-').collect();
                        (lp[0].parse::<u64>().unwrap(), lp[1].parse::<u64>().unwrap())
                    });
                    let seq = if auto_seq {
                        match last_ms_seq {
                            Some((lms, lseq)) if lms == ms => lseq + 1,
                            _ if ms == 0 => 1,
                            _ => 0,
                        }
                    } else {
                        explicit_seq.unwrap()
                    };
                    if ms == 0 && seq == 0 {
                        "-ERR The ID specified in XADD must be greater than 0-0\r\n".to_string()
                    } else {
                        let valid = match last_ms_seq {
                            Some((lms, lseq)) => ms > lms || (ms == lms && seq > lseq),
                            None => true,
                        };
                        if !valid {
                            "-ERR The ID specified in XADD is equal or smaller than the target stream top item\r\n".to_string()
                        } else {
                            let final_id = format!("{}-{}", ms, seq);
                            entries.push(StreamEntry { id: final_id.clone(), fields });
                            format!("${}\r\n{}\r\n", final_id.len(), final_id)
                        }
                    }
                } else {
                    "-ERR Invalid type\r\n".to_string()
                }
            }
            "XRANGE" => {
                let key = &args[1];
                let start = &args[2];
                let end = &args[3];
                let parse_id = |s: &str, default_seq: u64, is_min: bool| -> (u64, u64) {
                    if s == "-" {
                        (0, 0)
                    } else if s == "+" {
                        (u64::MAX, u64::MAX)
                    } else if s.contains('-') {
                        let p: Vec<&str> = s.split('-').collect();
                        (p[0].parse().unwrap(), p[1].parse().unwrap())
                    } else {
                        (s.parse().unwrap(), default_seq)
                    }
                };
                let (start_ms, start_seq) = parse_id(start, 0, true);
                let (end_ms, end_seq) = parse_id(end, u64::MAX, false);
                let store = store.lock().unwrap();
                match store.get(key) {
                    Some(Entry { value: Value::Stream(entries), .. }) => {
                        let matched: Vec<&StreamEntry> = entries.iter().filter(|e| {
                            let p: Vec<&str> = e.id.split('-').collect();
                            let ms: u64 = p[0].parse().unwrap();
                            let seq: u64 = p[1].parse().unwrap();
                            (ms, seq) >= (start_ms, start_seq) && (ms, seq) <= (end_ms, end_seq)
                        }).collect();
                        let mut resp = format!("*{}\r\n", matched.len());
                        for entry in &matched {
                            resp.push_str(&format!("*2\r\n${}\r\n{}\r\n", entry.id.len(), entry.id));
                            resp.push_str(&format!("*{}\r\n", entry.fields.len() * 2));
                            for (k, v) in &entry.fields {
                                resp.push_str(&format!("${}\r\n{}\r\n", k.len(), k));
                                resp.push_str(&format!("${}\r\n{}\r\n", v.len(), v));
                            }
                        }
                        resp
                    }
                    _ => "*0\r\n".to_string(),
                }
            }
            _ => "-ERR unknown command\r\n".to_string(),
        };
        reader.get_mut().write_all(response.as_bytes()).unwrap();
    }
}
