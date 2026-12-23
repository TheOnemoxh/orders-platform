export type SagaState =
  | "RESERVING_INVENTORY"
  | "CHARGING_PAYMENT"
  | "SCHEDULING_SHIPMENT"
  | "CONFIRMED"
  | "CANCELLING_SHIPMENT"
  | "REFUNDING_PAYMENT"
  | "RELEASING_INVENTORY"
  | "CANCELLED"
  | "REQUIRES_ATTENTION";

export type OrderStatus = "PENDING" | "CONFIRMED" | "CANCELLED" | "REQUIRES_ATTENTION";

export interface TimelineEntry {
  id: number;
  at: string;
  kind: "state" | "command" | "reply" | "event" | "timeout" | "ignored" | "manual";
  name: string;
  state: SagaState;
  detail: Record<string, unknown>;
}

export interface Order {
  id: string;
  customer_id: string;
  status: OrderStatus;
  saga_state: SagaState;
  currency: string;
  total_cents: number | null;
  failure_reason: string | null;
  items: { sku: string; quantity: number; unit_price_cents: number | null }[];
  shipping_address: { line1: string; city: string; country: string };
  tracking_number: string | null;
  stuck_in?: string | null;
  created_at: string;
  finished_at: string | null;
  timeline?: TimelineEntry[];
}

export interface Product {
  sku: string;
  name: string;
  price_cents: number;
  stock_on_hand: number;
  reserved: number;
  available: number;
}

/** One saga log entry pushed by the server, with the order's state at that moment. */
export interface SagaEvent extends TimelineEntry {
  order_id: string;
  order_status: OrderStatus;
  saga_state: SagaState;
  tracking_number: string | null;
  finished_at: string | null;
}

export interface PublicConfig {
  step_timeout_seconds: number;
  retry_delays: number[];
  compensation_retry_seconds: number[];
  max_compensation_attempts: number;
}

export interface PaymentFaults {
  failure_rate: number;
  latency_ms: number;
  decline_all: boolean;
}

export interface ShippingFaults {
  latency_ms: number;
  fail_all: boolean;
}

export interface NewOrder {
  customer_id: string;
  items: { sku: string; quantity: number }[];
  shipping_address: { line1: string; city: string; country: string };
}

async function call<T>(path: string, init?: RequestInit): Promise<{ data: T; response: Response }> {
  const response = await fetch(`/api${path}`, {
    ...init,
    headers: { "Content-Type": "application/json", ...init?.headers },
  });
  if (!response.ok) {
    const body = await response.json().catch(() => ({}));
    const detail = typeof body.detail === "string" ? body.detail : response.statusText;
    throw new Error(`${response.status}: ${detail}`);
  }
  return { data: (await response.json()) as T, response };
}

export const api = {
  orders: () => call<Order[]>("/orders/orders?limit=15").then((r) => r.data),
  order: (id: string) => call<Order>(`/orders/orders/${id}`).then((r) => r.data),
  products: () => call<Product[]>("/inventory/products").then((r) => r.data),
  config: () => call<PublicConfig>("/orders/config").then((r) => r.data),
  cancelOrder: (id: string) =>
    call<Order>(`/orders/orders/${id}/cancel`, { method: "POST", body: "{}" }).then((r) => r.data),
  placeOrder: async (body: NewOrder, idempotencyKey: string) => {
    const { data, response } = await call<Order>("/orders/orders", {
      method: "POST",
      body: JSON.stringify(body),
      headers: { "Idempotency-Key": idempotencyKey },
    });
    return { order: data, replayed: response.headers.get("Idempotent-Replayed") === "true" };
  },
  paymentFaults: () => call<PaymentFaults>("/payment/admin/chaos").then((r) => r.data),
  setPaymentFaults: (f: PaymentFaults) =>
    call<PaymentFaults>("/payment/admin/chaos", { method: "PUT", body: JSON.stringify(f) }),
  shippingFaults: () => call<ShippingFaults>("/shipping/admin/chaos").then((r) => r.data),
  setShippingFaults: (f: ShippingFaults) =>
    call<ShippingFaults>("/shipping/admin/chaos", { method: "PUT", body: JSON.stringify(f) }),
};

export const money = (cents: number | null | undefined, currency = "USD") =>
  cents == null
    ? "price pending"
    : new Intl.NumberFormat("en-US", { style: "currency", currency }).format(cents / 100);
