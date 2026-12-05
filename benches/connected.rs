use std::hint::black_box;
use std::time::{Duration, Instant};

use async_kernel::{Config as KernelConfig, Ivar, Scheduler};
use persistent_connection::{Closable, Config, Persistent};
use time_ns::Time;

const N: u32 = 1_000_000;

#[derive(Clone)]
struct Conn(Ivar<()>);

impl Closable for Conn {
    async fn close(&self) {
        let _ = self.0.fill(());
    }

    fn is_closed(&self) -> bool {
        self.0.is_full()
    }

    fn close_finished(&self) -> impl Future<Output = ()> + 'static {
        self.0.read()
    }
}

fn report(name: &str, spent: Duration) {
    let tenths = spent.as_nanos() * 10 / u128::from(N);
    println!("{name:<24} {:>5}.{} ns/call", tenths / 10, tenths % 10);
}

fn main() {
    let mut s = Scheduler::new(&KernelConfig::default(), Time::EPOCH).expect("scheduler");
    let h = s.handle();
    let (connected, current) = s
        .block_on(async move {
            let p: Persistent<Conn, ()> = Persistent::new(
                &h,
                Config::new("bench"),
                || async { Ok(()) },
                |()| async { Ok(Conn(Ivar::new())) },
            );
            p.connected().await;
            let t = Instant::now();
            for _ in 0..N {
                black_box(p.connected().await);
            }
            let connected = t.elapsed();
            let t = Instant::now();
            for _ in 0..N {
                black_box(p.current_connection());
            }
            let current = t.elapsed();
            p.close().await;
            (connected, current)
        })
        .expect("runs");
    report("connected()", connected);
    report("current_connection()", current);
}
