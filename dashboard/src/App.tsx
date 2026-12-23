import { useCallback, useEffect, useRef, useState } from "react";
import { api, money, type Order, type Product, type PublicConfig, type SagaEvent } from "./api";
import { humanState } from "./describe";
import { FaultPanel } from "./FaultPanel";
import { MessageLog } from "./MessageLog";
import { NewOrderForm } from "./NewOrderForm";
import { TrackMap } from "./TrackMap";

const host = window.location.hostname;
// Undefined: the local compose ports. Empty string: hide the link (e.g. on the public demo).
const TOOLS = [
  { label: "Traces", href: import.meta.env.VITE_JAEGER_URL ?? `http://${host}:16686` },
  { label: "Metrics", href: import.meta.env.VITE_GRAFANA_URL ?? `http://${host}:3000` },
  { label: "Queues", href: import.meta.env.VITE_RABBITMQ_URL ?? `http://${host}:15672` },
].filter((tool) => tool.href !== "");

function headline(order: Order): string {
  switch (order.status) {
    case "CONFIRMED":
      return `Confirmed. ${money(order.total_cents)} charged, tracking ${order.tracking_number}.`;
    case "CANCELLED":
      return `Cancelled because ${order.failure_reason ?? "the saga was undone"}.`;
    case "REQUIRES_ATTENTION":
      return `Waiting for a person: ${order.failure_reason}. It resumes by itself when that service answers.`;
    default:
      return `In progress: ${humanState(order.saga_state)}…`;
  }
}

function duration(order: Order): string | null {
  if (!order.finished_at) return null;
  const ms = new Date(order.finished_at).getTime() - new Date(order.created_at).getTime();
  return ms < 1000 ? `${ms} ms` : `${(ms / 1000).toFixed(1)} s`;
}

const CANCELLABLE = new Set(["RESERVING_INVENTORY", "CHARGING_PAYMENT", "SCHEDULING_SHIPMENT", "CONFIRMED"]);

/** Apply a pushed event to an order we already have, without asking the server again. */
function patch(order: Order, e: SagaEvent): Order {
  return {
    ...order,
    status: e.order_status,
    saga_state: e.saga_state,
    tracking_number: e.tracking_number ?? order.tracking_number,
    finished_at: e.finished_at,
  };
}

export function App() {
  const [orders, setOrders] = useState<Order[]>([]);
  const [products, setProducts] = useState<Product[]>([]);
  const [selected, setSelected] = useState<Order | null>(null);
  const [config, setConfig] = useState<PublicConfig | null>(null);
  const [live, setLive] = useState(false);
  const [loadError, setLoadError] = useState<string | null>(null);
  const [actionError, setActionError] = useState<string | null>(null);
  const selectedId = useRef<string | null>(null);
  const pending = useRef(new Map<string, ReturnType<typeof setTimeout>>());
  const known = useRef(new Set<string>());

  const refreshOrder = useCallback(async (id: string) => {
    const fresh = await api.order(id);
    setOrders((list) => {
      const others = list.filter((o) => o.id !== id);
      const next = [fresh, ...others].sort((a, b) => b.created_at.localeCompare(a.created_at)).slice(0, 15);
      known.current = new Set(next.map((o) => o.id));
      return next;
    });
    if (selectedId.current === id) setSelected(fresh);
  }, []);

  const select = useCallback(
    (order: Order) => {
      selectedId.current = order.id;
      setSelected(order);
      void refreshOrder(order.id);
    },
    [refreshOrder],
  );

  useEffect(() => {
    Promise.all([api.orders(), api.products()])
      .then(([o, p]) => {
        setOrders(o);
        known.current = new Set(o.map((order) => order.id));
        setProducts(p);
        if (o[0]) select(o[0]);
      })
      .catch(() => setLoadError("The order service is not answering. Is the stack running?"));
    api.config().then(setConfig).catch(() => setConfig(null));
  }, [select]);

  useEffect(() => {
    const source = new EventSource("/api/orders/orders/events");
    source.onopen = () => setLive(true);
    source.onerror = () => setLive(false);
    source.addEventListener("saga", (e) => {
      const event = JSON.parse((e as MessageEvent).data) as SagaEvent;
      const id = event.order_id;
      // The event carries the order's new state: update the list in place. Only the order
      // on screen (its timeline) and a brand-new order are fetched, at most every 150 ms.
      setOrders((list) => list.map((o) => (o.id === id ? patch(o, event) : o)));
      const needsFetch = id === selectedId.current || !known.current.has(id);
      const stockMoved = event.kind === "reply" && event.name.startsWith("inventory.");
      if (stockMoved && !pending.current.has("products")) {
        pending.current.set(
          "products",
          setTimeout(() => {
            pending.current.delete("products");
            void api.products().then(setProducts);
          }, 300),
        );
      }
      if (!needsFetch || pending.current.has(id)) return;
      pending.current.set(
        id,
        setTimeout(() => {
          pending.current.delete(id);
          void refreshOrder(id);
        }, 150),
      );
    });
    return () => source.close();
  }, [refreshOrder]);

  return (
    <div className="page">
      <header className="masthead">
        <div>
          <h1>Orders Platform</h1>
          <p>
            Place an order and watch it travel through five services. Break one of them and watch
            the saga undo its work.
          </p>
        </div>
        <nav aria-label="Observability tools">
          <span className={live ? "live live-on" : "live"}>{live ? "Live" : "Reconnecting"}</span>
          {TOOLS.map((t) => (
            <a key={t.label} href={t.href} target="_blank" rel="noreferrer">
              {t.label}
            </a>
          ))}
        </nav>
      </header>

      {loadError && (
        <p className="note note-error" role="alert">
          {loadError}
        </p>
      )}

      <main className="layout">
        <aside className="controls">
          <NewOrderForm products={products} onPlaced={select} />
          <FaultPanel config={config} />
          <HowItWorks config={config} />
        </aside>

        <section className="stage" aria-live="polite">
          {selected ? (
            <>
              <div className="stage-head">
                <h2>
                  Order {selected.id.slice(0, 8)}
                  <span className={`status status-${selected.status.toLowerCase()}`}>
                    {selected.status.replace("_", " ").toLowerCase()}
                  </span>
                </h2>
                <p className="stage-summary">{headline(selected)}</p>
                <p className="stage-meta">
                  {selected.items.map((i) => `${i.quantity} × ${i.sku}`).join(", ")}, to{" "}
                  {selected.shipping_address.city} ({selected.shipping_address.country})
                  {duration(selected) && `, settled in ${duration(selected)}`}
                </p>
              </div>
              {CANCELLABLE.has(selected.saga_state) && (
                <button
                  type="button"
                  className="secondary cancel-order"
                  onClick={() => {
                    setActionError(null);
                    api
                      .cancelOrder(selected.id)
                      .then((o) => void refreshOrder(o.id))
                      .catch((err: Error) => setActionError(`Not cancelled. ${err.message}`));
                  }}
                >
                  {selected.status === "CONFIRMED" ? "Cancel and refund this order" : "Cancel this order"}
                </button>
              )}
              {actionError && (
                <p className="note note-error" role="alert">
                  {actionError}
                </p>
              )}
              <TrackMap order={selected} />
              <h3 className="log-title">Messages, in the order the orchestrator saw them</h3>
              <MessageLog timeline={selected.timeline ?? []} />
            </>
          ) : (
            <div className="empty">
              <h2>No orders yet</h2>
              <p>Place one on the left. Its route through the services will appear here.</p>
            </div>
          )}
        </section>

        <aside className="history" aria-labelledby="history-title">
          <h2 id="history-title">Recent orders</h2>
          <ul>
            {orders.map((o) => (
              <li key={o.id}>
                <button
                  type="button"
                  className={o.id === selected?.id ? "order-row order-row-selected" : "order-row"}
                  onClick={() => select(o)}
                  aria-pressed={o.id === selected?.id}
                >
                  <span className={`dot dot-${o.status.toLowerCase()}`} aria-hidden="true" />
                  <span className="order-id">{o.id.slice(0, 8)}</span>
                  <span className="order-total">
                    {o.total_cents == null && o.status !== "PENDING" ? "no charge" : money(o.total_cents)}
                  </span>
                  <span className="order-state">{humanState(o.saga_state)}</span>
                </button>
              </li>
            ))}
          </ul>
        </aside>
      </main>
    </div>
  );
}

function HowItWorks({ config }: { config: PublicConfig | null }) {
  const timeout = config ? `${config.step_timeout_seconds} s` : "a few seconds";
  return (
    <details className="panel how">
      <summary>How it works</summary>
      <p>
        Your order is a <strong>saga</strong>: the order service asks inventory, payments and
        shipping to do their part, one message at a time over RabbitMQ, and remembers every answer.
      </p>
      <p>
        If a step fails or a service stays quiet for {timeout}, it undoes what was done in reverse
        order: cancel the booking, refund the card, put the stock back. Every service writes its
        change and its message in one database transaction (an <strong>outbox</strong>), and
        ignores a message it has already handled, so nothing is lost or done twice.
      </p>
      <p>
        Orders and fault switches on this public demo are reset regularly.
      </p>
    </details>
  );
}
