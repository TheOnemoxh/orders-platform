import { describe, expect, it } from "vitest";
import type { TimelineEntry } from "./api";
import { detail, sentence, service } from "./describe";

const entry = (over: Partial<TimelineEntry>): TimelineEntry => ({
  id: 1,
  at: "2026-01-01T00:00:00Z",
  kind: "command",
  name: "payment.charge",
  state: "CHARGING_PAYMENT",
  detail: {},
  ...over,
});

describe("describe", () => {
  it("turns messages into sentences", () => {
    expect(sentence(entry({}))).toBe("Asked payments to charge the card");
    expect(sentence(entry({ kind: "ignored", name: "payment.charged" }))).toBe(
      "The card was charged (too late, ignored)",
    );
    expect(sentence(entry({ kind: "timeout", name: "x" }))).toBe("Gave up waiting while charging the card");
  });

  it("explains actions taken by people", () => {
    expect(sentence(entry({ kind: "manual", name: "cancel" }))).toBe("The customer cancelled the order");
    expect(sentence(entry({ kind: "manual", name: "resume", state: "REQUIRES_ATTENTION" }))).toBe(
      "An operator resumed the stuck step",
    );
    expect(service(entry({ kind: "manual", name: "cancel" }))).toBe("orders");
  });

  it("adds the useful detail", () => {
    expect(detail(entry({ detail: { amount_cents: 1250 } }))).toBe("$12.50");
    expect(detail(entry({ kind: "reply", name: "payment.declined", detail: { reason: "no funds" } }))).toBe(
      "no funds",
    );
  });
});
