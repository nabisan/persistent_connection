use std::cell::{Cell, RefCell};
use std::collections::VecDeque;
use std::fmt;
use std::future::Future;
use std::rc::Rc;

use async_kernel::{Config as KernelConfig, Handle, Ivar, Scheduler};
use expect_test::expect;
use persistent_connection::{Closable, Config, Event, Failed, Jitter, Persistent};
use time_ns::{Span, Time};

type Err = &'static str;
type P = Persistent<Conn, Err>;

fn run<F: Future<Output = ()> + 'static>(f: impl FnOnce(Handle) -> F) {
    let mut s = Scheduler::new(&KernelConfig::default(), Time::EPOCH).expect("scheduler");
    let h = s.handle();
    let limit = h.time_source().with_timeout(Span::hours(1), f(h.clone()));
    s.block_on(limit)
        .expect("runs")
        .expect("scenario finishes within an hour of virtual time");
}

fn at(h: &Handle) -> String {
    let ms = h.time_source().now().unix_ns() / 1_000_000;
    format!("{:>4}.{:03}", ms / 1000, ms % 1000)
}

async fn sleep_until(h: &Handle, secs: i64) {
    h.time_source()
        .at(Time::EPOCH.checked_add(Span::seconds(secs)).expect("time"))
        .await;
}

#[derive(Clone)]
struct Conn(Rc<(u32, Ivar<()>)>);

impl fmt::Debug for Conn {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(f, "c{}", self.0.0)
    }
}

impl Closable for Conn {
    async fn close(&self) {
        let _ = self.0.1.fill(());
    }

    fn is_closed(&self) -> bool {
        self.0.1.is_full()
    }

    fn close_finished(&self) -> impl Future<Output = ()> + 'static {
        self.0.1.read()
    }
}

enum Plan {
    Refuse(Err),
    RefuseAfter(i64, Err),
    Accept,
    AcceptAfter(i64),
}

struct Server {
    h: Handle,
    addresses: RefCell<VecDeque<Result<&'static str, Err>>>,
    plan: RefCell<VecDeque<Plan>>,
    attempts: Cell<u32>,
    conns: RefCell<Vec<Conn>>,
    print_attempts: Cell<bool>,
}

impl Server {
    fn new(h: &Handle, plan: Vec<Plan>) -> Rc<Server> {
        Rc::new(Server {
            h: h.clone(),
            addresses: RefCell::new(VecDeque::new()),
            plan: RefCell::new(plan.into()),
            attempts: Cell::new(0),
            conns: RefCell::new(Vec::new()),
            print_attempts: Cell::new(false),
        })
    }

    fn address(&self) -> Result<&'static str, Err> {
        self.addresses.borrow_mut().pop_front().unwrap_or(Ok("a"))
    }

    async fn connect(&self, _: &'static str) -> Result<Conn, Err> {
        self.attempts.set(self.attempts.get() + 1);
        if self.print_attempts.get() {
            println!("{} attempt {}", at(&self.h), self.attempts.get());
        }
        let plan = self
            .plan
            .borrow_mut()
            .pop_front()
            .unwrap_or(Plan::Refuse("refused"));
        match plan {
            Plan::Refuse(e) => return Err(e),
            Plan::RefuseAfter(t, e) => {
                self.h.time_source().after(Span::seconds(t)).await;
                return Err(e);
            }
            Plan::Accept => {}
            Plan::AcceptAfter(s) => self.h.time_source().after(Span::seconds(s)).await,
        }
        let n = u32::try_from(self.conns.borrow().len()).expect("few") + 1;
        let c = Conn(Rc::new((n, Ivar::new())));
        self.conns.borrow_mut().push(c.clone());
        Ok(c)
    }

    fn kill_at(self: &Rc<Server>, n: usize, secs: i64) {
        let s = self.clone();
        drop(self.h.spawn(async move {
            sleep_until(&s.h, secs).await;
            let c = s.conns.borrow()[n - 1].clone();
            println!("{} server closes {c:?}", at(&s.h));
            c.close().await;
        }));
    }
}

fn config(h: &Handle, jitter: Jitter) -> Config<&'static str, Conn, Err> {
    let h = h.clone();
    let mut c = Config::new("test server");
    c.jitter = jitter;
    c.on_event = Box::new(move |e| {
        println!("{} {e:?}", at(&h));
        Box::pin(async {})
    });
    c
}

fn persistent(h: &Handle, s: &Rc<Server>, c: Config<&'static str, Conn, Err>) -> P {
    let (s1, s2) = (s.clone(), s.clone());
    Persistent::new(
        h,
        c,
        move || {
            let s = s1.clone();
            async move { s.address() }
        },
        move |a| {
            let s = s2.clone();
            async move { s.connect(a).await }
        },
    )
}

fn first_try() {
    run(|h| async move {
        let s = Server::new(&h, vec![Plan::Accept]);
        let p = persistent(&h, &s, config(&h, Jitter::Off));
        let c = p.connected().await;
        println!("{} connected {c:?}", at(&h));
        p.close().await;
        println!(
            "{} closed {}, c1 closed {}",
            at(&h),
            p.is_closed(),
            s.conns.borrow()[0].is_closed()
        );
        p.close().await;
        println!(
            "{} after close: connected {:?}, current {:?}, or_failed {:?}",
            at(&h),
            p.connected().await,
            p.current_connection(),
            p.connected_or_failed_to_connect().await
        );
        h.time_source().after(Span::minutes(1)).await;
        println!("{} attempts {}", at(&h), s.attempts.get());
    });
    expect!(
        r#"
           0.000 AttemptingToConnect
           0.000 ObtainedAddress("a")
           0.000 Connected(c1)
           0.000 connected Some(c1)
           0.000 closed true, c1 closed true
           0.000 Disconnected
           0.000 after close: connected None, current None, or_failed Err(Closed)
          60.000 attempts 1
        "#
    );
}

fn retries_and_dedup() {
    run(|h| async move {
        let s = Server::new(
            &h,
            vec![
                Plan::Refuse("refused"),
                Plan::Refuse("refused"),
                Plan::Refuse("timeout"),
                Plan::Refuse("refused"),
                Plan::Accept,
            ],
        );
        s.print_attempts.set(true);
        let p = persistent(&h, &s, config(&h, Jitter::Off));
        let c = p.connected().await;
        println!("{} connected {c:?}", at(&h));
    });
    expect!(
        r#"
         0.000 AttemptingToConnect
         0.000 ObtainedAddress("a")
         0.000 attempt 1
         0.000 FailedToConnect("refused")
        10.000 attempt 2
        20.000 attempt 3
        20.000 FailedToConnect("timeout")
        30.000 attempt 4
        30.000 FailedToConnect("refused")
        40.000 attempt 5
        40.000 Connected(c1)
        40.000 connected Some(c1)
        40.000 Disconnected
        "#
    );
}

fn reconnect_timing() {
    run(|h| async move {
        let s = Server::new(
            &h,
            vec![
                Plan::Refuse("refused"),
                Plan::Refuse("refused"),
                Plan::Accept,
                Plan::Accept,
                Plan::Accept,
            ],
        );
        s.kill_at(1, 25);
        s.kill_at(2, 500);
        let p = persistent(&h, &s, config(&h, Jitter::Off));
        sleep_until(&h, 600).await;
        println!("{} current {:?}", at(&h), p.current_connection());
    });
    expect!(
        r#"
          0.000 AttemptingToConnect
          0.000 ObtainedAddress("a")
          0.000 FailedToConnect("refused")
         20.000 Connected(c1)
         25.000 server closes c1
         25.000 Disconnected
         30.000 AttemptingToConnect
         30.000 ObtainedAddress("a")
         30.000 Connected(c2)
        500.000 server closes c2
        500.000 Disconnected
        500.000 AttemptingToConnect
        500.000 ObtainedAddress("a")
        500.000 Connected(c3)
        600.000 current Some(c3)
        600.000 Disconnected
        "#
    );
}

fn seeded_jitter() {
    run(|h| async move {
        let s = Server::new(&h, vec![]);
        s.print_attempts.set(true);
        let p = persistent(&h, &s, config(&h, Jitter::Seed(42)));
        sleep_until(&h, 55).await;
        p.close().await;
    });
    expect!(
        r#"
         0.000 AttemptingToConnect
         0.000 ObtainedAddress("a")
         0.000 attempt 1
         0.000 FailedToConnect("refused")
        11.755 attempt 2
        19.292 attempt 3
        29.150 attempt 4
        38.372 attempt 5
        47.760 attempt 6
        "#
    );
}

fn address_changes() {
    run(|h| async move {
        let s = Server::new(&h, vec![]);
        s.addresses.borrow_mut().extend([
            Ok("a"),
            Ok("a"),
            Err("no address"),
            Err("no address"),
            Ok("b"),
            Err("refused"),
        ]);
        s.plan.borrow_mut().extend([
            Plan::Refuse("refused"),
            Plan::Refuse("refused"),
            Plan::Refuse("refused"),
        ]);
        let p = persistent(&h, &s, config(&h, Jitter::Off));
        sleep_until(&h, 55).await;
        p.close().await;
    });
    expect!(
        r#"
         0.000 AttemptingToConnect
         0.000 ObtainedAddress("a")
         0.000 FailedToConnect("refused")
        20.000 FailedToConnect("no address")
        40.000 ObtainedAddress("b")
        40.000 FailedToConnect("refused")
        "#
    );
}

fn close_while_waiting() {
    run(|h| async move {
        let s = Server::new(&h, vec![]);
        let p = persistent(&h, &s, config(&h, Jitter::Off));
        sleep_until(&h, 5).await;
        p.close().await;
        println!("{} closed", at(&h));
        h.time_source().after(Span::minutes(1)).await;
        println!("{} attempts {}", at(&h), s.attempts.get());
    });
    expect!(
        r#"
         0.000 AttemptingToConnect
         0.000 ObtainedAddress("a")
         0.000 FailedToConnect("refused")
         5.000 closed
        65.000 attempts 1
        "#
    );
}

fn close_in_flight() {
    run(|h| async move {
        let s = Server::new(&h, vec![Plan::AcceptAfter(5)]);
        let p = persistent(&h, &s, config(&h, Jitter::Off));
        sleep_until(&h, 1).await;
        p.close().await;
        println!(
            "{} closed, c1 closed {}",
            at(&h),
            s.conns.borrow()[0].is_closed()
        );
        h.time_source().after(Span::minutes(1)).await;
        println!("{} attempts {}", at(&h), s.attempts.get());
    });
    expect!(
        r#"
         0.000 AttemptingToConnect
         0.000 ObtainedAddress("a")
         5.000 Connected(c1)
         5.000 closed, c1 closed true
         5.000 Disconnected
        65.000 attempts 1
        "#
    );
}

fn dont_reconnect() {
    run(|h| async move {
        let s = Server::new(&h, vec![Plan::Accept, Plan::Accept]);
        s.kill_at(1, 10);
        let p = persistent(&h, &s, config(&h, Jitter::Off));
        p.connected().await;
        p.close_when_current_connection_is_closed();
        println!(
            "{} still {:?}, closed {}",
            at(&h),
            p.current_connection(),
            p.is_closed()
        );
        p.close_finished().await;
        println!(
            "{} close finished, closed {}, connected {:?}",
            at(&h),
            p.is_closed(),
            p.connected().await
        );
        h.time_source().after(Span::minutes(1)).await;
        println!("{} attempts {}", at(&h), s.attempts.get());
    });
    expect!(
        r#"
         0.000 AttemptingToConnect
         0.000 ObtainedAddress("a")
         0.000 Connected(c1)
         0.000 still Some(c1), closed false
        10.000 server closes c1
        10.000 Disconnected
        10.000 close finished, closed true, connected None
        70.000 attempts 1
        "#
    );
}

fn connected_skips_closed() {
    run(|h| async move {
        let s = Server::new(&h, vec![Plan::Accept, Plan::Accept]);
        s.kill_at(1, 1);
        let mut c = config(&h, Jitter::Off);
        let h2 = h.clone();
        c.on_event = Box::new(move |e| {
            println!("{} {e:?}", at(&h2));
            let h = h2.clone();
            Box::pin(async move {
                if matches!(e, Event::Connected(_)) {
                    h.time_source().after(Span::seconds(3)).await;
                    println!("{} Connected handler done", at(&h));
                }
            })
        });
        let p = persistent(&h, &s, c);
        sleep_until(&h, 2).await;
        println!("{} current {:?} (closed)", at(&h), p.current_connection());
        let c = p.connected().await;
        println!("{} connected {c:?}", at(&h));
    });
    expect!(
        r#"
         0.000 AttemptingToConnect
         0.000 ObtainedAddress("a")
         0.000 Connected(c1)
         1.000 server closes c1
         2.000 current Some(c1) (closed)
         3.000 Connected handler done
         3.000 Disconnected
        10.000 AttemptingToConnect
        10.000 ObtainedAddress("a")
        10.000 Connected(c2)
        10.000 connected Some(c2)
        "#
    );
}

fn connected_or_failed() {
    run(|h| async move {
        let s = Server::new(&h, vec![Plan::Refuse("refused"), Plan::Accept]);
        let p = persistent(&h, &s, config(&h, Jitter::Off));
        let r = p.connected_or_failed_to_connect().await;
        println!("{} {r:?}", at(&h));
        sleep_until(&h, 5).await;
        let r = p.connected_or_failed_to_connect().await;
        println!("{} {r:?}", at(&h));
        let r = p.connected_or_failed_to_connect().await;
        println!("{} {r:?}", at(&h));
        p.close().await;
        let r: Result<Conn, Failed<Err>> = p.connected_or_failed_to_connect().await;
        println!("{} {r:?}", at(&h));
    });
    expect!(
        r#"
         0.000 AttemptingToConnect
         0.000 ObtainedAddress("a")
         0.000 FailedToConnect("refused")
         0.000 Err(Connect("refused"))
        10.000 Connected(c1)
        10.000 Ok(c1)
        10.000 Ok(c1)
        10.000 Err(Closed)
        10.000 Disconnected
        "#
    );
}

fn slow_failure() {
    run(|h| async move {
        let s = Server::new(&h, vec![Plan::RefuseAfter(4, "timeout"), Plan::Accept]);
        s.print_attempts.set(true);
        let p = persistent(&h, &s, config(&h, Jitter::Off));
        p.connected().await;
        p.close().await;
    });
    expect!(
        r#"
         0.000 AttemptingToConnect
         0.000 ObtainedAddress("a")
         0.000 attempt 1
         4.000 FailedToConnect("timeout")
        10.000 attempt 2
        10.000 Connected(c1)
        10.000 Disconnected
        "#
    );
}

fn or_failed_then_close() {
    run(|h| async move {
        let s = Server::new(&h, vec![Plan::Refuse("refused"), Plan::AcceptAfter(30)]);
        let p = persistent(&h, &s, config(&h, Jitter::Off));
        p.connected_or_failed_to_connect()
            .await
            .expect_err("refused");
        let q = p.clone();
        let h2 = h.clone();
        drop(h.spawn(async move {
            let r = q.connected_or_failed_to_connect().await;
            println!("{} waiter {r:?}", at(&h2));
        }));
        sleep_until(&h, 20).await;
        p.close().await;
        println!("{} closed", at(&h));
    });
    expect!(
        r#"
         0.000 AttemptingToConnect
         0.000 ObtainedAddress("a")
         0.000 FailedToConnect("refused")
        20.000 waiter Err(Closed)
        40.000 Connected(c1)
        40.000 closed
        40.000 Disconnected
        "#
    );
}

fn late_subscriber() {
    run(|h| async move {
        let s = Server::new(&h, vec![Plan::Accept, Plan::Accept]);
        s.kill_at(1, 30);
        let p = persistent(&h, &s, Config::new("quiet"));
        p.connected().await;
        let h2 = h.clone();
        p.subscribe(move |e: &Event<(), Conn, Err>| println!("{} bus {e:?}", at(&h2)));
        sleep_until(&h, 40).await;
        p.close().await;
    });
    expect!(
        r"
         0.000 bus Connected(c1)
        30.000 server closes c1
        30.000 bus Disconnected
        30.000 bus AttemptingToConnect
        30.000 bus ObtainedAddress(())
        30.000 bus Connected(c2)
        40.000 bus Disconnected
        "
    );
}

fn drop_last_handle() {
    run(|h| async move {
        let s = Server::new(&h, vec![Plan::Accept]);
        let p = persistent(&h, &s, config(&h, Jitter::Off));
        let q = p.clone();
        p.connected().await;
        drop(p);
        h.time_source().after(Span::seconds(1)).await;
        println!(
            "{} one handle left, c1 closed {}",
            at(&h),
            s.conns.borrow()[0].is_closed()
        );
        drop(q);
        h.time_source().after(Span::seconds(1)).await;
        println!(
            "{} all dropped, c1 closed {}",
            at(&h),
            s.conns.borrow()[0].is_closed()
        );
        h.time_source().after(Span::minutes(1)).await;
        println!("{} attempts {}", at(&h), s.attempts.get());
    });
    expect!(
        r#"
         0.000 AttemptingToConnect
         0.000 ObtainedAddress("a")
         0.000 Connected(c1)
         1.000 one handle left, c1 closed false
         1.000 Disconnected
         2.000 all dropped, c1 closed true
        62.000 attempts 1
        "#
    );
}

expect_test::main!(
    first_try,
    retries_and_dedup,
    reconnect_timing,
    seeded_jitter,
    address_changes,
    close_while_waiting,
    close_in_flight,
    dont_reconnect,
    connected_skips_closed,
    connected_or_failed,
    slow_failure,
    or_failed_then_close,
    late_subscriber,
    drop_last_handle,
);
