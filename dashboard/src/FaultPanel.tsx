import { useEffect, useRef, useState } from "react";
import { api, type PaymentFaults, type ShippingFaults } from "./api";

const CLEAR_PAYMENT: PaymentFaults = { failure_rate: 0, latency_ms: 0, decline_all: false };
const CLEAR_SHIPPING: ShippingFaults = { latency_ms: 0, fail_all: false };

export function FaultPanel() {
  const [payment, setPayment] = useState<PaymentFaults>(CLEAR_PAYMENT);
  const [shipping, setShipping] = useState<ShippingFaults>(CLEAR_SHIPPING);
  const [error, setError] = useState<string | null>(null);
  const loaded = useRef(false);

  useEffect(() => {
    Promise.all([api.paymentFaults(), api.shippingFaults()])
      .then(([p, s]) => {
        setPayment(p);
        setShipping(s);
        loaded.current = true;
      })
      .catch(() => setError("Fault settings could not be loaded."));
  }, []);

  useEffect(() => {
    if (!loaded.current) return;
    const t = setTimeout(() => {
      Promise.all([api.setPaymentFaults(payment), api.setShippingFaults(shipping)])
        .then(() => setError(null))
        .catch(() => setError("Fault settings were not saved. Try again."));
    }, 250);
    return () => clearTimeout(t);
  }, [payment, shipping]);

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
          max={15000}
          step={500}
          value={payment.latency_ms}
          onChange={(e) => setPayment({ ...payment, latency_ms: Number(e.target.value) })}
        />
        <small>Orders stop waiting after 10 s and undo what was done.</small>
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
          onChange={(e) => setPayment({ ...payment, failure_rate: Number(e.target.value) })}
        />
        <small>Failures are retried after 0.5, 2, 5 and 15 s, then parked in a dead-letter queue.</small>
      </label>

      <label className="toggle">
        <input
          type="checkbox"
          checked={shipping.fail_all}
          onChange={(e) => setShipping({ ...shipping, fail_all: e.target.checked })}
        />
        <span>Every carrier is down</span>
      </label>

      {active && (
        <button
          type="button"
          className="secondary"
          onClick={() => {
            setPayment(CLEAR_PAYMENT);
            setShipping(CLEAR_SHIPPING);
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
