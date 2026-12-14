//! A local store on a spawner of its own, as in a browser: no tokio
//! runtime, just a queue of futures polled on this thread.

use std::future::Future;
use std::pin::Pin;
use std::sync::{Arc, Mutex};
use std::task::{Context, Poll, Wake, Waker};

use tca::{BoxFuture, Effect, LocalStore, Reducer};

/// Futures spawned and not finished, polled in turn by [`Queue::run`].
#[derive(Clone, Default)]
struct Queue(Arc<Mutex<Vec<BoxFuture<()>>>>);

struct Noop;

impl Wake for Noop {
    fn wake(self: Arc<Self>) {}
}

impl Queue {
    fn spawn(&self, future: BoxFuture<()>) {
        self.0.lock().unwrap().push(future);
    }

    fn pending(&self) -> usize {
        self.0.lock().unwrap().len()
    }

    /// Polls every future, and `also`, until nothing new is ready.
    fn run(&self, also: &mut Pin<Box<dyn Future<Output = ()>>>) {
        let waker = Waker::from(Arc::new(Noop));
        let mut cx = Context::from_waker(&waker);
        for _ in 0..100 {
            let futures = std::mem::take(&mut *self.0.lock().unwrap());
            let mut left = Vec::new();
            for mut future in futures {
                if future.as_mut().poll(&mut cx).is_pending() {
                    left.push(future);
                }
            }
            let _ = also.as_mut().poll(&mut cx);
            self.0.lock().unwrap().extend(left);
        }
    }
}

#[derive(Debug, Default, PartialEq)]
struct State {
    seen: Vec<&'static str>,
}

enum Action {
    Both,
    Saw(&'static str),
    Wait,
    WaitBoth,
    Stop,
}

struct Feature;

impl Reducer for Feature {
    type State = State;
    type Action = Action;

    fn reduce(&self, state: &mut State, action: Action) -> Effect<Action> {
        match action {
            Action::Both => Effect::merge([
                Effect::future(async { Action::Saw("one") }),
                Effect::future(async { Action::Saw("two") }),
            ]),
            Action::Saw(what) => {
                state.seen.push(what);
                Effect::none()
            }
            Action::Wait => {
                Effect::run(|_| std::future::pending::<()>()).cancellable("wait", false)
            }
            Action::WaitBoth => Effect::merge([
                Effect::run(|_| std::future::pending::<()>()),
                Effect::run(|_| std::future::pending::<()>()),
            ])
            .cancellable("wait", false),
            Action::Stop => Effect::cancel("wait"),
        }
    }
}

fn store() -> (
    LocalStore<Feature>,
    Queue,
    Pin<Box<dyn Future<Output = ()>>>,
) {
    let queue = Queue::default();
    let spawner = queue.clone();
    let store = LocalStore::with_spawner(
        move |future| spawner.spawn(future),
        State::default(),
        Feature,
    );
    let run = Box::pin(store.run());
    (store, queue, run)
}

#[test]
fn merged_effects_run_on_the_spawner() {
    let (store, queue, mut run) = store();
    store.send(Action::Both);
    queue.run(&mut run);
    let mut seen = store.with_state(|s| s.seen.clone());
    seen.sort();
    assert_eq!(seen, ["one", "two"]);
    assert_eq!(queue.pending(), 0, "every effect ends");
}

#[test]
fn a_cancelled_effect_stops_on_the_spawner() {
    let (store, queue, mut run) = store();
    store.send(Action::Wait);
    queue.run(&mut run);
    assert_eq!(queue.pending(), 1, "the effect waits");
    store.send(Action::Stop);
    queue.run(&mut run);
    assert_eq!(queue.pending(), 0, "cancelling ends it");
}

#[test]
fn cancelling_a_merge_stops_what_it_started() {
    let (store, queue, mut run) = store();
    store.send(Action::WaitBoth);
    queue.run(&mut run);
    assert_eq!(queue.pending(), 3, "the merge and both of its effects wait");
    store.send(Action::Stop);
    queue.run(&mut run);
    assert_eq!(queue.pending(), 0, "cancelling ends all three");
}
