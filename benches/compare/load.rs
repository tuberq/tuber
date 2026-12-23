// The load generator for run.sh. Blocking threads and raw TCP, so the clients
// cost less than the server does. Each connection waits for each reply: no
// pipelining. One file with no dependencies, built with rustc by run.sh.
//
// usage: load <addr> <mode> <conns> <jobs> <batch> <body_bytes>
//   mode: put | put-batch | reserve-delete | reserve-batch
// The reserve modes put <jobs> first, untimed, then time the drain.
// Prints: <mode> conns=<n> jobs=<n> secs=<s> jobs_sec=<n>
use std::io::{BufRead, BufReader, Read, Write};
use std::net::TcpStream;
use std::sync::Arc;
use std::sync::atomic::{AtomicUsize, Ordering};
use std::time::Instant;

fn line(r: &mut BufReader<TcpStream>, buf: &mut Vec<u8>) {
    buf.clear();
    r.read_until(b'\n', buf).unwrap();
    assert!(buf.ends_with(b"\r\n"), "short reply");
}

fn conn(addr: &str) -> (BufReader<TcpStream>, TcpStream) {
    let s = TcpStream::connect(addr).unwrap();
    s.set_nodelay(true).unwrap();
    (BufReader::new(s.try_clone().unwrap()), s)
}

fn num(b: &[u8]) -> usize {
    std::str::from_utf8(b).unwrap().trim().parse().unwrap()
}

// Take up to `n` jobs from the shared count. (`try_update`, its new name, needs
// a newer Rust.)
#[allow(deprecated)]
fn take(left: &AtomicUsize, n: usize) -> usize {
    let mut got = 0;
    let _ = left.fetch_update(Ordering::Relaxed, Ordering::Relaxed, |v| {
        got = v.min(n);
        if got == 0 { None } else { Some(v - got) }
    });
    got
}

fn producer(addr: &str, left: &AtomicUsize, batch: usize, size: usize) {
    let (mut r, mut s) = conn(addr);
    let mut b = Vec::new();
    s.write_all(b"use bench\r\n").unwrap();
    line(&mut r, &mut b);
    let body = vec![b'x'; size];
    let mut one = format!("0 0 60 {size}\r\n").into_bytes();
    one.extend(&body);
    one.extend(b"\r\n");
    let mut out = Vec::new();
    loop {
        let n = take(left, batch);
        if n == 0 {
            break;
        }
        out.clear();
        if batch == 1 {
            out.extend(b"put ");
            out.extend(&one);
        } else {
            out.extend(format!("put-batch {n} {}\r\n", one.len() * n).as_bytes());
            for _ in 0..n {
                out.extend(&one);
            }
        }
        s.write_all(&out).unwrap();
        line(&mut r, &mut b);
        if batch == 1 {
            assert!(
                b.starts_with(b"INSERTED "),
                "{}",
                String::from_utf8_lossy(&b)
            );
        } else {
            assert!(
                b.starts_with(b"INSERTED_BATCH "),
                "{}",
                String::from_utf8_lossy(&b)
            );
            assert_eq!(num(&b[15..]), n);
            for _ in 0..n {
                line(&mut r, &mut b);
                assert!(
                    b.starts_with(b"INSERTED "),
                    "{}",
                    String::from_utf8_lossy(&b)
                );
            }
        }
    }
}

// Untimed: `jobs` plain puts, pipelined 1,000 at a time, so it works on
// beanstalkd too, which has no put-batch.
fn preload(addr: &str, jobs: usize, size: usize) {
    let (mut r, mut s) = conn(addr);
    let mut b = Vec::new();
    s.write_all(b"use bench\r\n").unwrap();
    line(&mut r, &mut b);
    let mut put = format!("put 0 0 60 {size}\r\n").into_bytes();
    put.extend(std::iter::repeat(b'x').take(size));
    put.extend(b"\r\n");
    let mut left = jobs;
    let mut out = Vec::new();
    while left > 0 {
        let n = left.min(1000);
        out.clear();
        for _ in 0..n {
            out.extend(&put);
        }
        s.write_all(&out).unwrap();
        for _ in 0..n {
            line(&mut r, &mut b);
            assert!(
                b.starts_with(b"INSERTED "),
                "{}",
                String::from_utf8_lossy(&b)
            );
        }
        left -= n;
    }
}

// Read `RESERVED <id> <bytes>\r\n` (already in `b`) and its body.
fn reserved_id(r: &mut BufReader<TcpStream>, b: &[u8]) -> u64 {
    let t = std::str::from_utf8(&b[9..b.len() - 2]).unwrap();
    let mut it = t.split(' ');
    let id = it.next().unwrap().parse().unwrap();
    let len: usize = it.next().unwrap().parse().unwrap();
    let mut body = vec![0; len + 2];
    r.read_exact(&mut body).unwrap();
    id
}

fn worker(addr: &str, done: &AtomicUsize, jobs: usize, batch: usize) {
    let (mut r, mut s) = conn(addr);
    let mut b = Vec::new();
    s.write_all(b"watch bench\r\n").unwrap();
    line(&mut r, &mut b);
    s.write_all(b"ignore default\r\n").unwrap();
    line(&mut r, &mut b);
    let mut ids = Vec::with_capacity(batch);
    while done.load(Ordering::Relaxed) < jobs {
        if batch == 1 {
            s.write_all(b"reserve-with-timeout 0\r\n").unwrap();
            line(&mut r, &mut b);
            if !b.starts_with(b"RESERVED ") {
                assert!(
                    b.starts_with(b"TIMED_OUT"),
                    "{}",
                    String::from_utf8_lossy(&b)
                );
                break;
            }
            let id = reserved_id(&mut r, &b);
            s.write_all(format!("delete {id}\r\n").as_bytes()).unwrap();
            line(&mut r, &mut b);
            assert!(b.starts_with(b"DELETED"), "{}", String::from_utf8_lossy(&b));
            done.fetch_add(1, Ordering::Relaxed);
        } else {
            s.write_all(format!("reserve-batch {batch}\r\n").as_bytes())
                .unwrap();
            line(&mut r, &mut b);
            assert!(
                b.starts_with(b"RESERVED_BATCH "),
                "{}",
                String::from_utf8_lossy(&b)
            );
            let n = num(&b[15..]);
            if n == 0 {
                break;
            }
            ids.clear();
            for _ in 0..n {
                line(&mut r, &mut b);
                ids.push(reserved_id(&mut r, &b));
            }
            let mut cmd = String::from("delete-batch");
            for id in &ids {
                cmd.push(' ');
                cmd.push_str(&id.to_string());
            }
            cmd.push_str("\r\n");
            s.write_all(cmd.as_bytes()).unwrap();
            line(&mut r, &mut b);
            assert!(
                b.starts_with(b"DELETED_BATCH "),
                "{}",
                String::from_utf8_lossy(&b)
            );
            let mut it = std::str::from_utf8(&b[14..]).unwrap().split_whitespace();
            let deleted: usize = it.next().unwrap().parse().unwrap();
            assert_eq!(deleted, n);
            done.fetch_add(n, Ordering::Relaxed);
        }
    }
}

fn main() {
    let a: Vec<String> = std::env::args().collect();
    let addr = a[1].clone();
    let mode = a[2].clone();
    let (conns, jobs, batch, size): (usize, usize, usize, usize) = (
        a[3].parse().unwrap(),
        a[4].parse().unwrap(),
        a[5].parse().unwrap(),
        a[6].parse().unwrap(),
    );
    let counter = Arc::new(AtomicUsize::new(0));
    let reserving = mode.starts_with("reserve");
    if reserving {
        preload(&addr, jobs, size);
    } else {
        counter.store(jobs, Ordering::Relaxed);
    }
    let batch = match mode.as_str() {
        "put" | "reserve-delete" => 1,
        "put-batch" | "reserve-batch" => batch,
        m => panic!("unknown mode {m}"),
    };
    let start = Instant::now();
    let hs: Vec<_> = (0..conns)
        .map(|_| {
            let (addr, c) = (addr.clone(), counter.clone());
            std::thread::spawn(move || {
                if reserving {
                    worker(&addr, &c, jobs, batch)
                } else {
                    producer(&addr, &c, batch, size)
                }
            })
        })
        .collect();
    for h in hs {
        h.join().unwrap();
    }
    let secs = start.elapsed().as_secs_f64();
    let n = if reserving {
        counter.load(Ordering::Relaxed)
    } else {
        jobs
    };
    assert_eq!(n, jobs, "not every job was handled");
    println!(
        "{mode} conns={conns} jobs={n} secs={secs:.3} jobs_sec={:.0}",
        n as f64 / secs
    );
}
