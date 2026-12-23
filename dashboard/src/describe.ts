import { money, type TimelineEntry } from "./api";

const SENTENCES: Record<string, string> = {
  "inventory.reserve": "Asked inventory to hold the items",
  "inventory.reserved": "Inventory is holding the items",
  "inventory.rejected": "Inventory refused",
  "inventory.release": "Asked inventory to put the items back",
  "inventory.released": "Inventory put the items back",
  "payment.charge": "Asked payments to charge the card",
  "payment.charged": "The card was charged",
  "payment.declined": "The card was declined",
  "payment.refund": "Asked payments to refund the card",
  "payment.refunded": "The card was refunded",
  "shipping.schedule": "Asked shipping to book a carrier",
  "shipping.scheduled": "A carrier was booked",
  "shipping.failed": "No carrier could take it",
  "shipping.cancel": "Asked shipping to cancel the booking",
  "shipping.cancelled": "The booking was cancelled",
  "order.confirmed": "Told everyone the order is confirmed",
  "order.cancelled": "Told everyone the order is cancelled",
  "order.requires_attention": "Asked a person to step in",
};

export function sentence(entry: TimelineEntry): string {
  if (entry.kind === "state") {
    return entry.name === "order accepted" ? "Order accepted" : `Moved to ${humanState(entry.state)}`;
  }
  if (entry.kind === "timeout") return `Gave up waiting while ${humanState(entry.state)}`;
  if (entry.kind === "manual") {
    return entry.name === "cancel"
      ? "The customer cancelled the order"
      : "An operator resumed the stuck step";
  }
  const base = SENTENCES[entry.name] ?? entry.name;
  return entry.kind === "ignored" ? `${base} (too late, ignored)` : base;
}

export function detail(entry: TimelineEntry): string | null {
  const d = entry.detail;
  if (typeof d.reason === "string" && entry.kind !== "ignored") return d.reason;
  if (entry.name === "inventory.reserved") return money(d.total_cents as number);
  if (entry.name === "payment.charge") return money(d.amount_cents as number);
  if (entry.name === "shipping.scheduled") return `${d.carrier}, tracking ${d.tracking_number}`;
  return null;
}

const STATE_WORDS: Record<string, string> = {
  RESERVING_INVENTORY: "reserving stock",
  CHARGING_PAYMENT: "charging the card",
  SCHEDULING_SHIPMENT: "booking a carrier",
  CONFIRMED: "confirmed",
  CANCELLING_SHIPMENT: "cancelling the booking",
  REFUNDING_PAYMENT: "refunding the card",
  RELEASING_INVENTORY: "releasing stock",
  CANCELLED: "cancelled",
  REQUIRES_ATTENTION: "needs a person",
};

export const humanState = (state: string) => STATE_WORDS[state] ?? state.toLowerCase();

export function service(entry: TimelineEntry): string {
  if (entry.kind === "state" || entry.kind === "timeout" || entry.kind === "manual") return "orders";
  const prefix = entry.name.split(".")[0];
  return prefix === "order" ? "orders" : prefix;
}
