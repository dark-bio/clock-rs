# Virtual Clock for Testing Blocking Code

[![](https://img.shields.io/crates/v/darkbio-clock.svg)](https://crates.io/crates/darkbio-clock)
[![](https://docs.rs/darkbio-clock/badge.svg)](https://docs.rs/darkbio-clock)
[![](https://github.com/dark-bio/clock-rs/actions/workflows/tests.yml/badge.svg)](https://github.com/dark-bio/clock-rs/actions/workflows/tests.yml)
[![License: BSD-3-Clause](https://img.shields.io/badge/license-BSD--3--Clause-blue.svg)](https://github.com/dark-bio/clock-rs/blob/main/LICENSE)

This crate provides a clock that tests can stop and advance, with blocking sleeps, condition variables and crossbeam timers that follow it. Code reads monotonic time, wall time and elapsed durations through a `Clock` handle instead of std's time calls. Production passes `Clock::real()`, and tests pass a clock from a `TestClock`, which moves only when the test advances it.

Sleeps, condvar waits and timers work on ordinary threads, with no async runtime involved. Advancing a test clock wakes and fires them, so a test runs a 5 s timeout without waiting 5 s.

Clocks are explicit handles, never globals or thread-locals. Parallel tests each own their clock, and worker threads follow the one they were handed.

## Quick start

Reading a clock, sleeping on it and waiting on its condvars work in every build. Timers need the `crossbeam` feature, and `TestClock` needs `test-clock`, without which `Clock` is zero-sized and always real. Enable `test-clock` only on a dev-dependency, which Cargo's resolver 2 or later, the default from the 2021 edition on, keeps out of normal builds. Pick the same version as the regular dependency, so the feature reaches the copy the code uses.

```toml
[dependencies]
darkbio-clock = "0.4"

[dev-dependencies]
darkbio-clock = { version = "0.4", features = ["test-clock"] }
```

```rust
# #[cfg(feature = "test-clock")] {
use darkbio_clock::TestClock;
use std::thread;
use std::time::Duration;

let mut tester = TestClock::new();
let clock = tester.clock();
let sleeper = thread::spawn(move || clock.sleep(Duration::from_secs(5)));

tester.wait_registered(1);
tester.advance(Duration::from_secs(5));
sleeper.join().unwrap();
# }
```

The sleeper registers its wait on the test clock, `wait_registered` returns once it has, and the advance releases it without any real waiting.

## Replacing std and crossbeam calls

Each call mirrors the std or crossbeam call it replaces. The clock is the receiver of the time calls and an argument when creating a condvar, and a timed condvar wait takes a deadline in place of a timeout.

| std or crossbeam | darkbio-clock |
|---|---|
| `Instant::now()` | `clock.now()` |
| `start.elapsed()` | `clock.elapsed(start)` |
| `SystemTime::now()` | `clock.system_time()` |
| `thread::sleep(duration)` | `clock.sleep(duration)` |
| `thread::sleep_until(deadline)`, unstable in std | `clock.sleep_until(deadline)` |
| `Condvar::new()` | `Condvar::new(&clock)` |
| `condvar.wait_timeout(guard, deadline - now)` | `condvar.wait_deadline(guard, deadline)` |
| `crossbeam_channel::after(d)` | `clock.after(d)` |
| `crossbeam_channel::at(t)` | `clock.at(t)` |
| `receiver.recv_timeout(d)` | `clock.recv_timeout(&receiver, d)` |
| `receiver.recv_deadline(t)` | `clock.recv_deadline(&receiver, t)` |

`Mutex` and `Condvar` come from this crate's `sync` module in place of `std::sync`. Everything else they offer keeps std's names, arguments, results and poisoning.

## Locks

A condvar waits on this crate's `Mutex`, because relocking after a wait needs the mutex, and a std guard does not give it back. The mutex wraps std's and keeps its behavior, with one exception. A wait that starts while its thread unwinds from a panic, on a guard taken before the panic, poisons the mutex. Only a mutex that a clock's condvar waits on needs to change, and every other lock can stay std's.

rustc's `let_underscore_lock` lint knows only std's guards, so it misses `let _ = mutex.lock()` on this crate's mutex, which unlocks at once. The allow-by-default `let_underscore_drop` lint catches it.

`wait_deadline` returns once notified or once the condvar's clock reaches the deadline. As with std's, its `timed_out()` reports a timeout only if the deadline ended the wait, however late the mutex is relocked, and a notification the wait takes wins over a reached deadline. A `notify_one` ends at most one wait, one already waiting when it was sent. Callers still recheck their condition after every return, timeout or not, and a deadline worker picks its earliest deadline again.

There is no `wait_timeout`. A relative timeout computed as `deadline - now` overshoots when an advance lands between the subtraction and the wait, and on a test clock that overshoot is a hang. A condvar has no `Default` either, since its clock is always explicit.

## Timers

The `crossbeam` feature adds timers that crossbeam-channel's `select!` can wait on, and receives with a timeout. It re-exports `crossbeam_channel`, so callers can name its types at the version the clock uses. Without the feature, the crate has no dependencies. On the real clock, `after`, `at`, `recv_timeout` and `recv_deadline` are crossbeam's own.

On a test clock, `at(deadline)` returns a capacity-1 channel. The clock sends the deadline into it once an advance reaches it, or at once when it is already due. The message is the deadline itself, even after an advance that overshoots it, as crossbeam's is. `after(duration)` takes its deadline from the clock when called, and a duration past the end of `Instant`'s range returns a receiver that never fires.

An advance delivers every timer due by its target before any thread can read the new time from the clock. It still sends them one at a time, in deadline order and then in the order they were armed, and a `select!` already waiting takes the first one sent. So a waiting `select_biased!` over timers due at the same instant takes the one armed first, while on the real clock, where they become ready together, it takes the first of their arms. The two agree when each arm arms its own timer, as `recv(clock.at(deadline))` does.

A test clock's timers stay connected until the `TestClock` and every `Clock` handle are gone, so a consumed timer stays connected and empty, as crossbeam's does. The cost is test-only. Memory grows with the timers a test clock delivers, and a timer whose receiver was dropped still counts in `wait_timers` and `next_deadline` until it fires.

`recv_timeout` and `recv_deadline` keep crossbeam's precedence, where a buffered message or a disconnection wins over the timeout. On a test clock, a clock timer due by the receive's deadline holds its message before the receive can time out, so it wins too. They are clock methods, because a receiver's own methods of the same names would shadow an extension trait's. On a test clock, a waiting receive arms a timer that `wait_timers` counts until it fires or the receive returns.

## Testing on a test clock

### Moving time

A test clock starts at the real monotonic and wall times, so until a test moves it, a stray `Instant::now()` or `SystemTime::now()` reads nearly the same time. A test meant to catch such reads advances first and pins wall time with `set_system_time`. `advance` and `advance_to` move both together, and `set_system_time` jumps wall time alone, forwards or backwards, the way an NTP correction does. Only the `TestClock` moves time, and its controls take `&mut self`, so each clock has one driver. A `Clock` handle reads, sleeps and creates condvars and timers, but cannot advance.

An advance jumps straight to its target. Where every period matters, advance one period and wait for its effect before the next. A test clock never moves by itself, so a deadline nobody advances to never passes, and the test hangs. `cargo test` never stops a hung test, so run tests under a runner that does, such as cargo-nextest with `slow-timeout = { period = "60s", terminate-after = 2 }`.

Dropping the `TestClock` stops all advances. Sleeps still waiting then never end, condvar waits end only when notified, and unfired timers never fire while a `Clock` handle lives. Once the last handle is gone too, those timers disconnect, and a `select!` on one sees that arm ready with an error. So advance past their deadlines before dropping the `TestClock`.

### Waiting for threads

An advance returns once the sleeps and deadline waits it reaches are woken and its due timers hold their messages, not once any thread has acted. Wait for the effect itself, such as a result or a message, before checking it.

An advance wakes only the waits whose deadlines it reaches, and never counts as a notification. Every other wait keeps waiting until it is notified or reached.

`wait_registered(n)` returns once at least `n` clock sleeps or condvar waits are registered, timed or not. A wait stays registered from the moment it starts waiting until it returns. So the count includes a thread that a notification or an advance has woken but that has not run yet. An earlier registration counts too, so the count proves no progress on its own.

`wait_parked(n)` returns once at least `n` registered waits are parked, with their deadlines unreached or absent, and no notification on this clock is outstanding. A notification stays outstanding until every wait it ended has returned. So a woken thread that has not run yet holds the barrier, on whichever condvar of the clock it waits.

Use `wait_parked` before moving time or reading a worker's deadline. Its count must cover every worker the test expects to park, and the test must control the work they receive. A worker that exits never counts again. Neither wait has a timeout of its own, so rely on the runner's timeout above.

Neither wait sees a thread blocked in a crossbeam receive, a `select!` or a mutex, or a thread busy outside clock waits. So with `crossbeam`, `wait_timers(n)` waits for at least `n` armed timers instead, counting those of waiting receives. A timer armed earlier counts too, so the count proves no progress on its own.

`next_deadline()` returns the earliest deadline among the clock's registered waits and unfired timers, and advancing to it runs a test to its next timeout. A wait an advance has reached stays registered until its thread runs, and is reported at the current time, so advancing to the result stays valid. Await an advance's effect before reading the next deadline, for example with `wait_parked`. A `None` means no deadline is registered at that moment, since a running worker may still register one.

### Deadlines

A sleep takes its deadline when it is called, so a sleep that starts after an advance waits for a later time. Wait with `wait_registered` before advancing, since a sleep fixes its deadline when it registers, or take the deadline first and use `sleep_until`.

Take deadlines from the handle's own clock. An `Instant` does not record its clock, so a deadline from `Instant::now()` is silently read as test time. Only calls through the clock follow it, and std's and crossbeam's own time reads, sleeps, timeouts and timers stay on real time, which the lint below flags.

## Linting real-time calls

clippy's `disallowed-methods` can flag every real-time call that has a clock replacement. Put this list in a crate's `clippy.toml` and run clippy with warnings denied, and each stray call fails the build with a pointer to its replacement. This repository's `make lint` checks every entry against a real call.

```toml
disallowed-methods = [
    { path = "std::time::Instant::now", reason = "use Clock::now" },
    { path = "std::time::Instant::elapsed", reason = "use Clock::elapsed" },
    { path = "std::time::SystemTime::now", reason = "use Clock::system_time" },
    { path = "std::time::SystemTime::elapsed", reason = "use Clock::system_time" },
    { path = "std::thread::sleep", reason = "use Clock::sleep" },
    { path = "std::thread::park_timeout", reason = "use a clock condvar" },
    { path = "std::sync::Condvar::wait_timeout", reason = "use darkbio_clock::sync::Condvar" },
    { path = "std::sync::Condvar::wait_timeout_while", reason = "use darkbio_clock::sync::Condvar" },
    { path = "std::sync::mpsc::Receiver::recv_timeout", reason = "use a crossbeam receiver with Clock::recv_timeout" },
    { path = "crossbeam_channel::after", reason = "use Clock::after" },
    { path = "crossbeam_channel::at", reason = "use Clock::at" },
    { path = "crossbeam_channel::tick", reason = "arm Clock::at per period" },
    { path = "crossbeam_channel::Receiver::recv_timeout", reason = "use Clock::recv_timeout" },
    { path = "crossbeam_channel::Receiver::recv_deadline", reason = "use Clock::recv_deadline" },
    { path = "crossbeam_channel::Sender::send_timeout", reason = "select against a clock timer" },
    { path = "crossbeam_channel::Sender::send_deadline", reason = "select against a clock timer" },
    { path = "crossbeam_channel::Select::select_timeout", reason = "select against a clock timer" },
    { path = "crossbeam_channel::Select::select_deadline", reason = "select against a clock timer" },
    { path = "crossbeam_channel::Select::ready_timeout", reason = "select against a clock timer" },
    { path = "crossbeam_channel::Select::ready_deadline", reason = "select against a clock timer" },
]
```

A site that needs real time opts out with `#[expect(clippy::disallowed_methods, reason = "...")]` on its function. Untimed std condvar waits and receives, `crossbeam_channel::never`, `Instant` arithmetic and untimed `select!` stay legal. A crate that does not depend on crossbeam ignores its entries.

clippy does not lint inside another crate's macros, so a timed arm, `default(timeout)`, in a `select!` or `select_biased!` can escape the lint. Write the timeout as a `recv(clock.after(timeout))` arm instead, which clippy checks as the caller's own code. Nor can clippy see real-time calls inside dependencies.

## License

This library is licensed under the [BSD 3-Clause License](https://github.com/dark-bio/clock-rs/blob/main/LICENSE).
