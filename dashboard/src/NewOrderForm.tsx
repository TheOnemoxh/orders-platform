import { useState } from "react";
import { api, money, type NewOrder, type Order, type Product } from "./api";

type Scenario = "works" | "declined" | "no-carrier" | "no-stock";

const SCENARIOS: { id: Scenario; label: string; hint: string }[] = [
  { id: "works", label: "Everything works", hint: "Stock, card and carrier all say yes." },
  { id: "declined", label: "The card is declined", hint: "Stock is put back on the shelf." },
  { id: "no-carrier", label: "No carrier delivers there", hint: "The card is refunded, then stock is released." },
  { id: "no-stock", label: "There is not enough stock", hint: "Nothing to undo: the order stops at once." },
];

const ADDRESS = { line1: "Cra 7 # 72-41", city: "Bogotá", country: "CO" };

function build(scenario: Scenario, sku: string, quantity: number, products: Product[]): NewOrder {
  const order: NewOrder = { customer_id: "demo", items: [{ sku, quantity }], shipping_address: ADDRESS };
  if (scenario === "declined") order.customer_id = "demo+decline";
  if (scenario === "no-carrier")
    order.shipping_address = { line1: "McMurdo Station", city: "Ross Island", country: "AQ" };
  if (scenario === "no-stock") {
    const scarce = [...products].sort((a, b) => a.available - b.available)[0];
    order.items = [{ sku: scarce.sku, quantity: Math.min(scarce.available + 1, 100) }];
  }
  return order;
}

export function NewOrderForm({
  products,
  onPlaced,
}: {
  products: Product[];
  onPlaced: (order: Order) => void;
}) {
  const [sku, setSku] = useState("KB-MECH-01");
  const [quantity, setQuantity] = useState(1);
  const [scenario, setScenario] = useState<Scenario>("works");
  const [last, setLast] = useState<{ body: NewOrder; key: string; id: string } | null>(null);
  const [message, setMessage] = useState<string | null>(null);
  const [busy, setBusy] = useState(false);

  async function place(body: NewOrder, key: string) {
    setBusy(true);
    setMessage(null);
    try {
      const { order, replayed } = await api.placeOrder(body, key);
      setLast({ body, key, id: order.id });
      setMessage(
        replayed
          ? `Same key, same order: ${order.id.slice(0, 8)} was returned again and nothing new was charged.`
          : null,
      );
      onPlaced(order);
    } catch (error) {
      setMessage(`The order was not placed. ${(error as Error).message}`);
    } finally {
      setBusy(false);
    }
  }

  const selected = products.find((p) => p.sku === sku);

  return (
    <form
      className="panel"
      onSubmit={(e) => {
        e.preventDefault();
        void place(build(scenario, sku, quantity, products), crypto.randomUUID());
      }}
    >
      <h2>Place an order</h2>
      <div className="field-row">
        <label className="field grow">
          <span>Product</span>
          <select value={sku} onChange={(e) => setSku(e.target.value)}>
            {products.map((p) => (
              <option key={p.sku} value={p.sku}>
                {p.name}, {money(p.price_cents)} ({p.available} left)
              </option>
            ))}
          </select>
        </label>
        <label className="field qty">
          <span>Qty</span>
          <input
            type="number"
            min={1}
            max={100}
            value={quantity}
            onChange={(e) => setQuantity(Math.max(1, Math.min(100, Number(e.target.value) || 1)))}
          />
        </label>
      </div>

      <fieldset className="scenarios">
        <legend>What should happen?</legend>
        {SCENARIOS.map((s) => (
          <label key={s.id} className="scenario">
            <input
              type="radio"
              name="scenario"
              value={s.id}
              checked={scenario === s.id}
              onChange={() => setScenario(s.id)}
            />
            <span>
              {s.label}
              <small>{s.hint}</small>
            </span>
          </label>
        ))}
      </fieldset>

      <button type="submit" className="primary" disabled={busy || !selected}>
        Place order
      </button>
      {last && (
        <button
          type="button"
          className="secondary"
          disabled={busy}
          onClick={() => void place(last.body, last.key)}
        >
          Send the same request again
        </button>
      )}
      {message && (
        <p className="note" role="status">
          {message}
        </p>
      )}
    </form>
  );
}
