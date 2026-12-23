use std::mem;
use std::time::{Duration, Instant};

use actix::{
    Actor, ActorContext, ActorFutureExt, AsyncContext, Context, Handler, ResponseFuture,
    SpawnHandle, WrapFuture,
};
use tokio::sync::oneshot;
use tracing::{Instrument, debug, info, instrument};

use crate::{
    system::dimplex::bluetooth,
    system::messages::{HeaterPoweredOffMessage, HeaterPoweredOnMessage, StopMessage},
    telemetry::{consumer_span, record_error},
};

/// How many attempts in a row have to fail over Bluetooth before the next one removes the host's
/// bond with the heater and pairs afresh. The heater can drop a bond, after which every attempt
/// fails the same way for good; a few are let through first, since BlueZ failing one attempt, or
/// the Remo app holding the heater for a while, is no reason to pair again.
const FAILURES_BEFORE_NEW_BOND: u32 = 3;

/// How one attempt ended.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum Attempt {
    /// The heater is now known to be in Manual at the setpoint.
    Confirmed,
    /// BlueZ failed a request, which is how a bond the heater no longer accepts shows.
    FailedOverBluetooth,
    /// It failed any other way.
    Failed,
}

/// Puts one Dimplex heater in Manual after its plug has powered it on, since it starts in
/// Standby and would not heat. It never touches the plug.
#[derive(Debug)]
pub struct DimplexActor {
    heater_name: String,
    bluetooth_address: String,
    /// The setpoint in °C the heater is put in Manual at.
    temperature: u8,
    /// How long a confirmation holds. Past it the heater is read again on the next "powered
    /// on", since it loses its mode whenever its power is cut and not only when the thermostat
    /// cuts it: a mains blip or a plug switched by hand leaves it in Standby just the same, and
    /// so does its own button.
    confirmation_max_age: Duration,
    state: State,
    /// How often the plug has been reported off. An attempt only counts if this is what it was
    /// when the attempt began: actix polls a cancelled future once more, so one that completes
    /// just as it is cancelled would otherwise confirm a heater that has lost its power.
    power_offs: u64,
    /// How many attempts in a row have failed over Bluetooth. Kept across the plug's power offs:
    /// a bond the heater has dropped fails every attempt, whenever it is made.
    bluetooth_failures: u32,
}

/// What is known of the heater since the thermostat last decided to switch its plug off.
#[derive(Debug)]
enum State {
    /// Nothing: the next "powered on" starts an attempt.
    Unconfirmed,
    /// An attempt is in flight. The thermostat reports the plug on every tick that switches it
    /// on, and one attempt at a time is enough. With it are the ticks waiting to hear how it
    /// ends: dropping them answers "not confirmed".
    Attempting(SpawnHandle, Vec<oneshot::Sender<bool>>),
    /// The heater was seen in Manual at the setpoint at this time, on the monotonic clock. It
    /// is not connected to again until that is `confirmation_max_age` ago, so that the link is
    /// left to the Remo app in between.
    Confirmed(Instant),
}

impl DimplexActor {
    #[instrument(name = "DimplexActor::new", skip_all, fields(
        heater.name = %heater_name,
        heater.bluetooth_address = %bluetooth_address,
    ))]
    pub fn new(
        heater_name: String,
        bluetooth_address: String,
        temperature: u8,
        confirmation_max_age: Duration,
    ) -> Self {
        Self {
            heater_name,
            bluetooth_address,
            temperature,
            confirmation_max_age,
            state: State::Unconfirmed,
            power_offs: 0,
            bluetooth_failures: 0,
        }
    }

    /// One attempt, whose failure is recorded here and tried again on the next tick that
    /// switches the plug on. With `forget_bond` it removes the host's bond with the heater
    /// first, so that it pairs afresh.
    #[instrument(name = "DimplexActor::ensure_manual", skip_all, fields(
        heater.name = %heater_name,
        heater.bluetooth_address = %bluetooth_address,
        heater.temperature = temperature,
        heater.forget_bond = forget_bond,
        heater.follow_up_outcome = tracing::field::Empty,
    ))]
    async fn ensure_manual(
        heater_name: String,
        bluetooth_address: String,
        temperature: u8,
        forget_bond: bool,
    ) -> Attempt {
        match bluetooth::ensure_manual(&bluetooth_address, temperature, forget_bond).await {
            Ok(outcome) => {
                tracing::Span::current()
                    .record("heater.follow_up_outcome", tracing::field::display(outcome));
                info!("Heater '{heater_name}' is in Manual at {temperature} °C ({outcome})");
                Attempt::Confirmed
            }
            Err(e) => {
                record_error!(&e);

                if e.over_bluetooth() {
                    Attempt::FailedOverBluetooth
                } else {
                    Attempt::Failed
                }
            }
        }
    }
}

/// A sender for how an attempt ends and the answer it gives to whoever waits for it. A sender
/// dropped with its attempt, such as one the plug's power off cancelled, answers "not
/// confirmed".
fn attempt_answer() -> (oneshot::Sender<bool>, ResponseFuture<bool>) {
    let (sender, receiver) = oneshot::channel();

    (
        sender,
        Box::pin(async move { receiver.await.unwrap_or(false) }),
    )
}

/// How many attempts in a row have failed over Bluetooth once `attempt` has ended, given how
/// many had before it. One that failed any other way neither adds to the row nor ends it: it
/// says nothing of the bond.
fn bluetooth_failures_after(bluetooth_failures: u32, attempt: Attempt) -> u32 {
    match attempt {
        Attempt::Confirmed => 0,
        Attempt::FailedOverBluetooth => bluetooth_failures + 1,
        Attempt::Failed => bluetooth_failures,
    }
}

impl Actor for DimplexActor {
    type Context = Context<Self>;

    #[instrument(name = "DimplexActor::started", skip_all, fields(
        heater.name = %self.heater_name,
    ))]
    fn started(&mut self, _: &mut Self::Context) {}

    #[instrument(name = "DimplexActor::stopped", level = "error", skip_all, fields(
        heater.name = %self.heater_name,
    ))]
    fn stopped(&mut self, _: &mut Self::Context) {}
}

impl Handler<HeaterPoweredOnMessage> for DimplexActor {
    type Result = ResponseFuture<bool>;

    /// Starts an attempt, unless one is running or the heater was confirmed less than
    /// `confirmation_max_age` ago, with no "powered off" since.
    ///
    /// Answers whether the heater is confirmed in Manual: at once for one confirmed recently,
    /// otherwise once the attempt has ended. The attempt does not depend on the answer being
    /// waited for, so a tick that is cancelled meanwhile does not cut it short.
    fn handle(&mut self, message: HeaterPoweredOnMessage, ctx: &mut Context<Self>) -> Self::Result {
        let span = consumer_span!(
            name = "DimplexActor::Handler<HeaterPoweredOnMessage>",
            message = HeaterPoweredOnMessage,
            parent = message.span_context,
            destination = "DimplexActor",
            heater.name = %self.heater_name,
        );
        let _enter = span.enter();

        match &mut self.state {
            State::Unconfirmed => {}
            State::Attempting(_, waiting) => {
                debug!("The previous attempt is still running");
                let (sender, answer) = attempt_answer();
                waiting.push(sender);
                return answer;
            }
            State::Confirmed(at) if at.elapsed() < self.confirmation_max_age => {
                debug!("The heater is already confirmed in Manual");
                return Box::pin(std::future::ready(true));
            }
            State::Confirmed(_) => debug!("The confirmation is too old, reading the heater again"),
        }

        let power_offs = self.power_offs;

        // The row starts again with the new bond, so that it gets as many attempts as the old
        // one did before it is given up in turn.
        let forget_bond = self.bluetooth_failures >= FAILURES_BEFORE_NEW_BOND;
        if forget_bond {
            self.bluetooth_failures = 0;
        }

        // The future is polled outside the handler's span, so it is instrumented with it to be
        // traced under it.
        let fut = Self::ensure_manual(
            self.heater_name.clone(),
            self.bluetooth_address.clone(),
            self.temperature,
            forget_bond,
        )
        .instrument(span.clone())
        .into_actor(self)
        .map(move |attempt, act, _| {
            // Whatever has become of the plug since: the bond is judged by the attempt alone.
            act.bluetooth_failures = bluetooth_failures_after(act.bluetooth_failures, attempt);

            // The plug has been reported off since the attempt began: the state is no longer
            // this attempt's, and whoever waited on it has been answered.
            if act.power_offs != power_offs {
                return;
            }

            let confirmed = attempt == Attempt::Confirmed;
            let state = if confirmed {
                State::Confirmed(Instant::now())
            } else {
                State::Unconfirmed
            };

            if let State::Attempting(_, waiting) = mem::replace(&mut act.state, state) {
                // A tick that has stopped waiting has dropped its receiver, which is no matter.
                for sender in waiting {
                    let _ = sender.send(confirmed);
                }
            }
        });

        let (sender, answer) = attempt_answer();
        self.state = State::Attempting(ctx.spawn(fut), vec![sender]);

        answer
    }
}

impl Handler<HeaterPoweredOffMessage> for DimplexActor {
    type Result = ();

    /// Forgets the confirmation, and cancels the attempt in flight, which would otherwise
    /// confirm a heater that has since lost its power.
    fn handle(
        &mut self,
        message: HeaterPoweredOffMessage,
        ctx: &mut Context<Self>,
    ) -> Self::Result {
        let span = consumer_span!(
            name = "DimplexActor::Handler<HeaterPoweredOffMessage>",
            message = HeaterPoweredOffMessage,
            parent = message.span_context,
            destination = "DimplexActor",
            heater.name = %self.heater_name,
        );
        let _enter = span.enter();

        // Whoever waited on that attempt hears that the heater is not confirmed, as the
        // senders are dropped with the state.
        if let State::Attempting(attempt, _) = mem::replace(&mut self.state, State::Unconfirmed) {
            debug!("The plug was switched off, cancelling the attempt in flight");
            ctx.cancel_future(attempt);
        }

        self.power_offs += 1;
    }
}

impl Handler<StopMessage> for DimplexActor {
    type Result = ();

    /// Stops without touching the heater; an attempt in flight is abandoned.
    fn handle(&mut self, _: StopMessage, ctx: &mut Context<Self>) -> Self::Result {
        ctx.stop();
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn bluetooth_failures_in_a_row_add_up() {
        let failures = (0..FAILURES_BEFORE_NEW_BOND).fold(0, |failures, _| {
            bluetooth_failures_after(failures, Attempt::FailedOverBluetooth)
        });

        assert_eq!(failures, FAILURES_BEFORE_NEW_BOND);
    }

    #[test]
    fn confirmed_attempt_ends_the_row() {
        assert_eq!(bluetooth_failures_after(2, Attempt::Confirmed), 0);
    }

    #[test]
    fn other_failure_neither_adds_to_the_row_nor_ends_it() {
        assert_eq!(bluetooth_failures_after(2, Attempt::Failed), 2);
    }
}
