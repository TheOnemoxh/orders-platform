import { useEffect, useRef, useState } from "react";
import { api, type PaymentFaults, type PublicConfig, type ShippingFaults } from "./api";

const CLEAR_PAYMENT: PaymentFaults = { failure_rate: 0, latency_ms: 0, decline_all: false };
const CLEAR_SHIPPING: ShippingFaults = { latency_ms: 0, fail_all: false };
const MAX_LATENCY_MS = 15_000; // the services refuse more (MAX_LATENCY_MS in their api.py)

const seconds = (s: number) => `${Number.isInteger(s) ? s : s.toFixed(1)} s`;

export function FaultPanel({ config }: { config: PublicConfig | null }) {
  const [payment, setPayment] = useState<PaymentFaults>(CLEAR_PAYMENT);
  const [shipping, setShipping] = useState<ShippingFaults>(CLEAR_SHIPPING);
  const [error, setError] = useState<string | null>(null);
  // Only what this visitor changed is saved: loading the current settings must never
  // write them back over a change someone else made in the meantime.
  const [edited, setEdited] = useState(0);
  const latest = useRef({ payment, shipping });
  latest.current = { payment, shipping };

  useEffect(() => {
    Promise.all([api.paymentFaults(), api.shippingFaults()])
      .then(([p, s]) => {
        setPayment(p);
        setShipping(s);
      })
      .catch(() => setError("Fault settings could not be loaded."));
  }, []);

  useEffect(() => {
    if (edited === 0) return;
    const t = setTimeout(() => {
      const { payment: p, shipping: s } = latest.current;
      Promise.all([api.setPaymentFaults(p), api.setShippingFaults(s)])
        .then(() => setError(null))
        .catch(() => setError("Fault settings were not saved. Try again in a moment."));
    }, 250);
    return () => clearTimeout(t);
  }, [edited]);

  const changePayment = (p: PaymentFaults) => {
    setPayment(p);
    setEdited((n) => n + 1);
  };
  const changeShipping = (s: ShippingFaults) => {
    setShipping(s);
    setEdited((n) => n + 1);
  };
  const timeout = config ? seconds(config.step_timeout_seconds) : "a few seconds";
  const retries = config ? config.retry_delays.map(seconds).join(", ") : "a few seconds";

  const active =
    payment.failure_rate > 0 || payment.latency_ms > 0 || payment.decline_all || shipping.fail_all;

  return (
    <section className="panel faults" aria-labelledby="faults-title">
      <h2 id="faults-title">Break something</h2>
      <p className="panel-intro">
        These switches change how the payment and shipping services behave for every new order.
      </p>

      <label className="field">
        <span>
          Payment answers after <strong>{(payment.latency_ms / 1000).toFixed(1)} s</strong>
        </span>
        <input
          type="range"
          min={0}
          max={MAX_LATENCY_MS}
          step={500}
          value={payment.latency_ms}
          onChange={(e) => changePayment({ ...payment, latency_ms: Number(e.target.value) })}
        />
        <small>Orders stop waiting after {timeout} and undo what was done.</small>
      </label>

      <label className="field">
        <span>
          Payment fails <strong>{Math.round(payment.failure_rate * 100)}%</strong> of the time
        </span>
        <input
          type="range"
          min={0}
          max={1}
          step={0.1}
          value={payment.failure_rate}
          onChange={(e) => changePayment({ ...payment, failure_rate: Number(e.target.value) })}
        />
        <small>Failures are retried after {retries}, then parked in a dead-letter queue.</small>
      </label>

      <label className="toggle">
        <input
          type="checkbox"
          checked={shipping.fail_all}
          onChange={(e) => changeShipping({ ...shipping, fail_all: e.target.checked })}
        />
        <span>Every carrier is down</span>
      </label>

      {active && (
        <button
          type="button"
          className="secondary"
          onClick={() => {
            changePayment(CLEAR_PAYMENT);
            changeShipping(CLEAR_SHIPPING);
          }}
        >
          Fix everything
        </button>
      )}
      {error && (
        <p className="note note-error" role="alert">
          {error}
        </p>
      )}
    </section>
  );
}
