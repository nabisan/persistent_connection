use std::cell::RefCell;
use std::fmt;
use std::future::{Future, poll_fn};
use std::mem;
use std::pin::{Pin, pin};
use std::rc::Rc;
use std::task::Poll;

use async_kernel::{Bus, Handle, Ivar, Subscriber, TimeSource};
use time_ns::{Span, Time};

pub type LocalFuture<T> = Pin<Box<dyn Future<Output = T>>>;
pub type OnEvent<A, C, E> = Box<dyn FnMut(Event<A, C, E>) -> LocalFuture<()>>;

pub trait Closable: Clone + 'static {
    fn close(&self) -> impl Future<Output = ()>;
    fn is_closed(&self) -> bool;
    fn close_finished(&self) -> impl Future<Output = ()> + 'static;
}

#[derive(Clone, Debug)]
pub enum Event<A, C, E> {
    AttemptingToConnect,
    ObtainedAddress(A),
    FailedToConnect(E),
    Connected(C),
    Disconnected,
}

impl<A, C: Clone, E: Clone> Event<A, C, E> {
    fn erase(&self) -> Event<(), C, E> {
        match self {
            Event::AttemptingToConnect => Event::AttemptingToConnect,
            Event::ObtainedAddress(_) => Event::ObtainedAddress(()),
            Event::FailedToConnect(e) => Event::FailedToConnect(e.clone()),
            Event::Connected(c) => Event::Connected(c.clone()),
            Event::Disconnected => Event::Disconnected,
        }
    }
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Jitter {
    Off,
    Seed(u64),
    Auto,
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub enum Failed<E> {
    Closed,
    Connect(E),
}

pub struct Config<A, C, E> {
    pub server_name: String,
    pub retry_delay: Box<dyn FnMut() -> Span>,
    pub jitter: Jitter,
    pub on_event: OnEvent<A, C, E>,
}

impl<A, C, E> Config<A, C, E> {
    pub fn new(server_name: impl Into<String>) -> Config<A, C, E> {
        Config {
            server_name: server_name.into(),
            retry_delay: Box::new(|| Span::seconds(10)),
            jitter: Jitter::Auto,
            on_event: Box::new(|_| Box::pin(async {})),
        }
    }
}

impl<A, C, E> fmt::Debug for Config<A, C, E> {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("Config")
            .field("server_name", &self.server_name)
            .field("jitter", &self.jitter)
            .finish_non_exhaustive()
    }
}

struct Rng(u64);

impl Rng {
    fn next(&mut self) -> u64 {
        self.0 = self.0.wrapping_add(0x9e37_79b9_7f4a_7c15);
        let mut z = self.0;
        z = (z ^ (z >> 30)).wrapping_mul(0xbf58_476d_1ce4_e5b9);
        z = (z ^ (z >> 27)).wrapping_mul(0x94d0_49bb_1331_11eb);
        z ^ (z >> 31)
    }

    fn jitter(&mut self, d: Span) -> Span {
        let max = i64::try_from(i128::from(d.ns()) * 3 / 10).expect("0.3 × i64 fits i64");
        if max <= 0 {
            return d;
        }
        let dist = i64::try_from(self.next() % max.cast_unsigned()).expect("below max");
        if self.next() & 1 == 1 {
            Span::nanoseconds(d.ns().saturating_add(dist))
        } else {
            Span::nanoseconds(d.ns() - dist)
        }
    }
}

fn fnv1a(s: &str) -> u64 {
    s.bytes().fold(0xcbf2_9ce4_8422_2325, |h, b| {
        (h ^ u64::from(b)).wrapping_mul(0x0100_0000_01b3)
    })
}

#[derive(Clone)]
enum Slot<C> {
    Ok(C),
    CloseStarted,
}

struct Current<C> {
    slot: Ivar<Slot<C>>,
    replaced: Ivar<()>,
}

impl<C> Current<C> {
    fn new() -> Current<C> {
        Current {
            slot: Ivar::new(),
            replaced: Ivar::new(),
        }
    }
}

struct State<C, E> {
    server_name: String,
    current: RefCell<Current<C>>,
    next_result: RefCell<Ivar<Result<C, E>>>,
    close_started: Ivar<()>,
    close_finished: Ivar<()>,
    dont_reconnect: Ivar<()>,
    events: Bus<Event<(), C, E>>,
    last: RefCell<Option<Event<(), C, E>>>,
}

impl<C: Closable, E: Clone + 'static> State<C, E> {
    fn slot(&self) -> Ivar<Slot<C>> {
        self.current.borrow().slot.clone()
    }

    fn set_slot(&self, s: Slot<C>) {
        let _ = self.slot().fill(s);
    }

    fn abort(&self) {
        let _ = self.close_started.fill(());
        let _ = self.close_finished.fill(());
        self.set_slot(Slot::CloseStarted);
    }

    fn stop(&self) -> Option<Stop> {
        if self.close_started.is_full() {
            self.set_slot(Slot::CloseStarted);
            Some(Stop::Closed)
        } else if self.dont_reconnect.is_full() {
            self.abort();
            Some(Stop::DontReconnect)
        } else {
            None
        }
    }

    async fn retry_or_stop(&self, ts: &TimeSource, at: Time) {
        let mut sleep = pin!(ts.at(at));
        let mut close = pin!(self.close_started.read());
        let mut dont = pin!(self.dont_reconnect.read());
        poll_fn(|cx| {
            if sleep.as_mut().poll(cx).is_ready()
                || close.as_mut().poll(cx).is_ready()
                || dont.as_mut().poll(cx).is_ready()
            {
                Poll::Ready(())
            } else {
                Poll::Pending
            }
        })
        .await;
    }

    async fn close(&self) {
        if self.close_started.fill(()).is_err() {
            self.close_finished.read().await;
            return;
        }
        if let Slot::Ok(c) = self.slot().read().await {
            c.close().await;
        }
        let _ = self.close_finished.fill(());
    }
}

#[derive(Clone, Copy, PartialEq, Eq)]
enum Stop {
    Closed,
    DontReconnect,
}

struct Run<A, C, E, G, K> {
    state: Rc<State<C, E>>,
    ts: TimeSource,
    retry_delay: Box<dyn FnMut() -> Span>,
    rng: Option<Rng>,
    on_event: OnEvent<A, C, E>,
    get_address: G,
    connect: K,
}

impl<A, C, E, G, GF, K, KF> Run<A, C, E, G, K>
where
    A: Clone + PartialEq + 'static,
    C: Closable,
    E: Clone + PartialEq + 'static,
    G: FnMut() -> GF,
    GF: Future<Output = Result<A, E>>,
    K: FnMut(A) -> KF,
    KF: Future<Output = Result<C, E>>,
{
    async fn emit(&mut self, e: Event<A, C, E>) {
        let erased = e.erase();
        self.state.events.write(&erased);
        *self.state.last.borrow_mut() = Some(erased);
        (self.on_event)(e).await;
    }

    async fn until_connected(&mut self) -> Result<(C, Time), Stop> {
        let (mut prev_addr, mut prev_err) = (None::<A>, None::<E>);
        loop {
            if let Some(stop) = self.state.stop() {
                return Err(stop);
            }
            let delay = (self.retry_delay)();
            let delay = self.rng.as_mut().map_or(delay, |r| r.jitter(delay));
            let ready_at = self.ts.now().checked_add(delay).unwrap_or(Time::MAX);
            let result = match (self.get_address)().await {
                Err(e) => Err(e),
                Ok(a) => {
                    if prev_addr.as_ref() != Some(&a) {
                        prev_addr = Some(a.clone());
                        self.emit(Event::ObtainedAddress(a.clone())).await;
                    }
                    (self.connect)(a).await
                }
            };
            let next = mem::take(&mut *self.state.next_result.borrow_mut());
            let _ = next.fill(result.clone());
            match result {
                Ok(c) => {
                    self.state.set_slot(Slot::Ok(c.clone()));
                    return Ok((c, ready_at));
                }
                Err(e) => {
                    if prev_err.as_ref() != Some(&e) {
                        prev_err = Some(e.clone());
                        self.emit(Event::FailedToConnect(e)).await;
                    }
                    self.state.retry_or_stop(&self.ts, ready_at).await;
                }
            }
        }
    }

    async fn run(mut self) {
        loop {
            self.emit(Event::AttemptingToConnect).await;
            let Ok((c, ready_at)) = self.until_connected().await else {
                return;
            };
            self.emit(Event::Connected(c.clone())).await;
            c.close_finished().await;
            let old = mem::replace(&mut *self.state.current.borrow_mut(), Current::new());
            let _ = old.replaced.fill(());
            self.emit(Event::Disconnected).await;
            self.state.retry_or_stop(&self.ts, ready_at).await;
            if self.state.stop().is_some() {
                return;
            }
        }
    }
}

struct Owner<C: Closable, E: Clone + 'static> {
    kernel: Handle,
    state: Rc<State<C, E>>,
}

impl<C: Closable, E: Clone + 'static> Drop for Owner<C, E> {
    fn drop(&mut self) {
        if !self.state.close_started.is_full() {
            let state = self.state.clone();
            drop(self.kernel.spawn(async move { state.close().await }));
        }
    }
}

pub struct Persistent<C: Closable, E: Clone + 'static>(Rc<Owner<C, E>>);

impl<C: Closable, E: Clone + 'static> Clone for Persistent<C, E> {
    fn clone(&self) -> Persistent<C, E> {
        Persistent(self.0.clone())
    }
}

impl<C: Closable, E: Clone + 'static> Persistent<C, E> {
    pub fn new<A, G, GF, K, KF>(
        h: &Handle,
        config: Config<A, C, E>,
        get_address: G,
        connect: K,
    ) -> Persistent<C, E>
    where
        A: Clone + PartialEq + 'static,
        E: PartialEq,
        G: FnMut() -> GF + 'static,
        GF: Future<Output = Result<A, E>> + 'static,
        K: FnMut(A) -> KF + 'static,
        KF: Future<Output = Result<C, E>> + 'static,
    {
        let ts = h.time_source();
        let rng = match config.jitter {
            Jitter::Off => None,
            Jitter::Seed(s) => Some(Rng(s)),
            Jitter::Auto => Some(Rng(
                ts.now().unix_ns().cast_unsigned() ^ fnv1a(&config.server_name)
            )),
        };
        let state = Rc::new(State {
            server_name: config.server_name,
            current: RefCell::new(Current::new()),
            next_result: RefCell::new(Ivar::new()),
            close_started: Ivar::new(),
            close_finished: Ivar::new(),
            dont_reconnect: Ivar::new(),
            events: Bus::new(),
            last: RefCell::new(None),
        });
        let run = Run {
            state: state.clone(),
            ts,
            retry_delay: config.retry_delay,
            rng,
            on_event: config.on_event,
            get_address,
            connect,
        };
        drop(h.spawn(run.run()));
        Persistent(Rc::new(Owner {
            kernel: h.clone(),
            state,
        }))
    }

    fn state(&self) -> &State<C, E> {
        &self.0.state
    }

    pub fn server_name(&self) -> &str {
        &self.state().server_name
    }

    pub async fn connected(&self) -> Option<C> {
        loop {
            let (slot, replaced) = {
                let cur = self.state().current.borrow();
                (cur.slot.clone(), cur.replaced.clone())
            };
            match slot.read().await {
                Slot::CloseStarted => return None,
                Slot::Ok(c) if c.is_closed() => replaced.read().await,
                Slot::Ok(c) => return Some(c),
            }
        }
    }

    pub fn current_connection(&self) -> Option<C> {
        match self.state().slot().peek() {
            Some(Slot::Ok(c)) => Some(c),
            Some(Slot::CloseStarted) | None => None,
        }
    }

    pub async fn connected_or_failed_to_connect(&self) -> Result<C, Failed<E>> {
        if self.is_closed() {
            return Err(Failed::Closed);
        }
        if let Some(c) = self.current_connection()
            && !c.is_closed()
        {
            return Ok(c);
        }
        let mut closed = pin!(self.state().close_started.read());
        let mut next = pin!(self.state().next_result.borrow().read());
        poll_fn(|cx| {
            if closed.as_mut().poll(cx).is_ready() {
                Poll::Ready(Err(Failed::Closed))
            } else if let Poll::Ready(r) = next.as_mut().poll(cx) {
                Poll::Ready(r.map_err(Failed::Connect))
            } else {
                Poll::Pending
            }
        })
        .await
    }

    pub async fn close(&self) {
        self.state().close().await;
    }

    pub fn is_closed(&self) -> bool {
        self.state().close_started.is_full()
    }

    pub async fn close_finished(&self) {
        self.state().close_finished.read().await;
    }

    pub fn close_when_current_connection_is_closed(&self) {
        let _ = self.state().dont_reconnect.fill(());
    }

    pub fn subscribe(&self, mut f: impl FnMut(&Event<(), C, E>) + 'static) -> Subscriber {
        let last = self.state().last.borrow().clone();
        if let Some(e) = last {
            f(&e);
        }
        self.state().events.subscribe(f)
    }

    pub fn unsubscribe(&self, s: Subscriber) -> bool {
        self.state().events.unsubscribe(s)
    }
}

impl<C: Closable, E: Clone + 'static> fmt::Debug for Persistent<C, E> {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("Persistent")
            .field("server_name", &self.server_name())
            .field("connected", &self.current_connection().is_some())
            .field("closed", &self.is_closed())
            .finish()
    }
}

#[cfg(test)]
mod tests {
    use super::{Rng, Span};

    #[test]
    fn jitter_stays_within_thirty_percent() {
        let mut r = Rng(7);
        let d = Span::seconds(10);
        let (mut lo, mut hi) = (i64::MAX, i64::MIN);
        for _ in 0..10_000 {
            let j = r.jitter(d).ns();
            lo = lo.min(j);
            hi = hi.max(j);
        }
        assert!(lo >= Span::seconds(7).ns() && hi < Span::seconds(13).ns());
        assert!(lo < Span::milliseconds(7_100).ns() && hi > Span::milliseconds(12_900).ns());
        assert_eq!(r.jitter(Span::nanoseconds(3)), Span::nanoseconds(3));
        assert_eq!(Rng(1).jitter(Span::ZERO), Span::ZERO);
    }
}
