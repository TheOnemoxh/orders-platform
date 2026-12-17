import { useCallback, useEffect, useRef, useState } from "react";
import { api, money, type Order, type Product } from "./api";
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
      return `Stuck because ${order.failure_reason}. Someone needs to replay the dead letters.`;
    default:
      return `In progress: ${humanState(order.saga_state)}…`;
  }
}

function duration(order: Order): string | null {
  if (!order.finished_at) return null;
  const ms = new Date(order.finished_at).getTime() - new Date(order.created_at).getTime();
  return ms < 1000 ? `${ms} ms` : `${(ms / 1000).toFixed(1)} s`;
}

export function App() {
  const [orders, setOrders] = useState<Order[]>([]);
  const [products, setProducts] = useState<Product[]>([]);
  const [selected, setSelected] = useState<Order | null>(null);
  const [live, setLive] = useState(false);
  const [loadError, setLoadError] = useState<string | null>(null);
  const selectedId = useRef<string | null>(null);
  const pending = useRef(new Map<string, ReturnType<typeof setTimeout>>());

  const refreshOrder = useCallback(async (id: string) => {
    const fresh = await api.order(id);
    setOrders((list) => {
      const others = list.filter((o) => o.id !== id);
      return [fresh, ...others].sort((a, b) => b.created_at.localeCompare(a.created_at)).slice(0, 15);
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
        setProducts(p);
        if (o[0]) select(o[0]);
      })
      .catch(() => setLoadError("The order service is not answering. Is the stack running?"));
  }, [select]);

  useEffect(() => {
    const source = new EventSource("/api/orders/orders/events");
    source.onopen = () => setLive(true);
    source.onerror = () => setLive(false);
    source.addEventListener("saga", (e) => {
      const { order_id } = JSON.parse((e as MessageEvent).data) as { order_id: string };
      // Several log lines arrive per step; fetch each order at most every 150 ms.
      if (pending.current.has(order_id)) return;
      pending.current.set(
        order_id,
        setTimeout(() => {
          pending.current.delete(order_id);
          void refreshOrder(order_id);
          void api.products().then(setProducts);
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
          <FaultPanel />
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
