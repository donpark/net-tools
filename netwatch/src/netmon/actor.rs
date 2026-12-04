use n0_future::time::{self, Duration, Instant};
use n0_watcher::Watchable;
pub(super) use os::Error;
use os::RouteMonitor;
use tokio::sync::mpsc;
use tracing::{debug, trace};

#[cfg(target_os = "android")]
use super::android as os;
#[cfg(bsd)]
use super::bsd as os;
#[cfg(target_os = "linux")]
use super::linux as os;
#[cfg(any(posix_minimal, illumos))]
use super::noop as os;
#[cfg(wasm_browser)]
use super::wasm_browser as os;
#[cfg(target_os = "windows")]
use super::windows as os;
use crate::interfaces::State;

/// The message sent by the OS specific monitors.
#[derive(Debug, Copy, Clone)]
pub(super) enum NetworkMessage {
    /// A change was detected.
    #[allow(dead_code)]
    Change,
}

/// How often we execute a check for big jumps in wall time.
#[cfg(not(any(target_os = "ios", target_os = "tvos", target_os = "android")))]
const POLL_WALL_TIME_INTERVAL: Duration = Duration::from_secs(15);
/// Set background polling time to 1h to effectively disable it on mobile,
/// to avoid increased battery usage. Sleep detection won't work this way there.
#[cfg(any(target_os = "ios", target_os = "tvos", target_os = "android"))]
const POLL_WALL_TIME_INTERVAL: Duration = Duration::from_secs(60 * 60);
const MON_CHAN_CAPACITY: usize = 16;
const ACTOR_CHAN_CAPACITY: usize = 16;

/// How long network messages must stop before the interfaces are read again.
const DEBOUNCE: Duration = Duration::from_millis(250);
/// How long after the first message of a burst the interfaces are read anyway.
const FIRST_LOOK: Duration = Duration::from_millis(100);

/// When to read the interfaces after network messages.
///
/// Every message moves the [`DEBOUNCE`] read later, so it comes once a burst
/// stops. A handover is such a burst, and connections keep sending into the
/// dead interface until the read: in a Linux lab replug the old addresses went
/// at 3 ms, the new address and default route came at 62-72 ms, and the read
/// came at 325 ms. So the first message of a burst also schedules a read
/// [`FIRST_LOOK`] later, which later messages do not move. A read publishes
/// only a changed state, so the trailing read after a first look that saw the
/// burst whole changes nothing.
#[derive(Debug, Default)]
struct Looks {
    /// The read [`FIRST_LOOK`] after the burst's first message, until taken.
    first: Option<Instant>,
    /// The read once messages stop; `None` between bursts.
    trailing: Option<Instant>,
}

#[derive(Debug, PartialEq, Eq)]
enum Look {
    First,
    Trailing,
}

impl Looks {
    fn on_message(&mut self, now: Instant) {
        if self.trailing.is_none() {
            self.first = Some(now + FIRST_LOOK);
        }
        self.trailing = Some(now + DEBOUNCE);
    }

    /// When the next read is due. The first look always comes before the
    /// trailing read, since [`FIRST_LOOK`] is shorter than [`DEBOUNCE`].
    fn next(&self) -> Option<Instant> {
        self.first.or(self.trailing)
    }

    /// Takes the read that [`Self::next`] named.
    fn take(&mut self) -> Option<Look> {
        if self.first.take().is_some() {
            return Some(Look::First);
        }
        self.trailing.take().map(|_| Look::Trailing)
    }
}

pub(super) struct Actor {
    /// Latest known interface state.
    interface_state: Watchable<State>,
    /// Latest observed wall time.
    wall_time: Instant,
    /// OS specific monitor.
    #[allow(dead_code)]
    route_monitor: RouteMonitor,
    mon_receiver: mpsc::Receiver<NetworkMessage>,
    actor_receiver: mpsc::Receiver<ActorMessage>,
    actor_sender: mpsc::Sender<ActorMessage>,
}

pub(super) enum ActorMessage {
    NetworkChange,
}

impl Actor {
    pub(super) async fn new() -> Result<Self, os::Error> {
        let interface_state = State::new().await;
        let wall_time = Instant::now();

        let (mon_sender, mon_receiver) = mpsc::channel(MON_CHAN_CAPACITY);
        let route_monitor = RouteMonitor::new(mon_sender)?;
        let (actor_sender, actor_receiver) = mpsc::channel(ACTOR_CHAN_CAPACITY);

        Ok(Actor {
            interface_state: Watchable::new(interface_state),
            wall_time,
            route_monitor,
            mon_receiver,
            actor_receiver,
            actor_sender,
        })
    }

    pub(super) fn state(&self) -> &Watchable<State> {
        &self.interface_state
    }

    pub(super) fn subscribe(&self) -> mpsc::Sender<ActorMessage> {
        self.actor_sender.clone()
    }

    pub(super) async fn run(mut self) {
        let mut looks = Looks::default();
        let mut pending_time_jump = false;
        let timer = time::sleep(DEBOUNCE);
        tokio::pin!(timer);
        let mut wall_time_interval = time::interval(POLL_WALL_TIME_INTERVAL);

        loop {
            tokio::select! {
                _ = &mut timer, if looks.next().is_some() => {
                    match looks.take() {
                        Some(Look::First) => self.handle_potential_change(false).await,
                        Some(Look::Trailing) => {
                            self.handle_potential_change(pending_time_jump).await;
                            pending_time_jump = false;
                        }
                        None => {}
                    }
                    if let Some(at) = looks.next() {
                        timer.as_mut().reset(at);
                    }
                }
                _ = wall_time_interval.tick() => {
                    trace!("tick: wall_time_interval");
                    if self.check_wall_time_advance() {
                        pending_time_jump = true;
                        looks.on_message(Instant::now());
                        timer.as_mut().reset(looks.next().expect("a look is due"));
                    }
                }
                event = self.mon_receiver.recv() => {
                    match event {
                        Some(NetworkMessage::Change) => {
                            trace!("network activity detected");
                            looks.on_message(Instant::now());
                            timer.as_mut().reset(looks.next().expect("a look is due"));
                        }
                        None => {
                            debug!("shutting down, network monitor receiver gone");
                            break;
                        }
                    }
                }
                msg = self.actor_receiver.recv() => {
                    match msg {
                        Some(ActorMessage::NetworkChange) => {
                            trace!("external network activity detected");
                            looks.on_message(Instant::now());
                            timer.as_mut().reset(looks.next().expect("a look is due"));
                        }
                        None => {
                            debug!("shutting down, actor receiver gone");
                            break;
                        }
                    }
                }
            }
        }
    }

    async fn handle_potential_change(&mut self, time_jumped: bool) {
        trace!("potential change");

        let mut new_state = State::new().await;
        let old_state = &self.interface_state.get();

        if time_jumped {
            new_state.last_unsuspend.replace(Instant::now());
        } else if old_state == &new_state {
            // No major changes, continue on
            debug!("no changes detected");
            return;
        }

        self.interface_state.set(new_state).ok();
    }

    /// Reports whether wall time jumped more than 150%
    /// of `POLL_WALL_TIME_INTERVAL`, indicating we probably just came out of sleep.
    fn check_wall_time_advance(&mut self) -> bool {
        let now = Instant::now();
        let jumped = if let Some(elapsed) = now.checked_duration_since(self.wall_time) {
            elapsed > POLL_WALL_TIME_INTERVAL * 3 / 2
        } else {
            false
        };

        self.wall_time = now;
        jumped
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn ms(n: u64) -> Duration {
        Duration::from_millis(n)
    }

    #[test]
    fn a_handover_burst_is_read_at_the_first_look() {
        // The lab replug: old addresses at 3 ms, the new ones by 72 ms.
        let t0 = Instant::now();
        let mut looks = Looks::default();
        for at in [3, 4, 62, 72] {
            looks.on_message(t0 + ms(at));
        }
        assert_eq!(looks.next(), Some(t0 + ms(103)));
        assert_eq!(looks.take(), Some(Look::First));
        assert_eq!(looks.next(), Some(t0 + ms(72) + DEBOUNCE));
        assert_eq!(looks.take(), Some(Look::Trailing));
        assert_eq!(looks.next(), None);
        assert_eq!(looks.take(), None);
    }

    #[test]
    fn messages_after_the_first_look_only_move_the_trailing_read() {
        let t0 = Instant::now();
        let mut looks = Looks::default();
        looks.on_message(t0);
        assert_eq!(looks.take(), Some(Look::First));
        looks.on_message(t0 + ms(150));
        assert_eq!(looks.next(), Some(t0 + ms(150) + DEBOUNCE));
        assert_eq!(looks.take(), Some(Look::Trailing));
    }

    #[test]
    fn the_next_burst_gets_its_own_first_look() {
        let t0 = Instant::now();
        let mut looks = Looks::default();
        looks.on_message(t0);
        looks.take();
        looks.take();
        looks.on_message(t0 + ms(1000));
        assert_eq!(looks.next(), Some(t0 + ms(1000) + FIRST_LOOK));
    }
}
