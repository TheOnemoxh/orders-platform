import { describe, expect, it } from "vitest";
import type { TimelineEntry } from "./api";
import { EDGES, edgeKey, journey, STATION } from "./track";

const move = (name: string, id = 0): TimelineEntry => ({
  id,
  at: "2026-01-01T00:00:00Z",
  kind: "state",
  name,
  state: name.split(" -> ")[1] as TimelineEntry["state"],
  detail: {},
});

describe("journey", () => {
  it("follows the happy path", () => {
    const j = journey([
      move("order accepted"),
      move("RESERVING_INVENTORY -> CHARGING_PAYMENT"),
      move("CHARGING_PAYMENT -> SCHEDULING_SHIPMENT"),
      move("SCHEDULING_SHIPMENT -> CONFIRMED"),
    ]);
    expect(j.path).toEqual([
      "ACCEPTED",
      "RESERVING_INVENTORY",
      "CHARGING_PAYMENT",
      "SCHEDULING_SHIPMENT",
      "CONFIRMED",
    ]);
    expect(j.current).toBe("CONFIRMED");
    expect(j.stuckAt).toBeNull();
  });

  it("runs compensations back along the lower line", () => {
    const j = journey([
      move("RESERVING_INVENTORY -> CHARGING_PAYMENT"),
      move("CHARGING_PAYMENT -> SCHEDULING_SHIPMENT"),
      move("SCHEDULING_SHIPMENT -> REFUNDING_PAYMENT"),
      move("REFUNDING_PAYMENT -> RELEASING_INVENTORY"),
      move("RELEASING_INVENTORY -> CANCELLED"),
    ]);
    expect(j.travelled.has("SCHEDULING_SHIPMENT>REFUNDING_PAYMENT")).toBe(true);
    expect(j.current).toBe("CANCELLED");
  });

  it("marks where a compensation got stuck", () => {
    const j = journey([
      move("RESERVING_INVENTORY -> CHARGING_PAYMENT"),
      move("CHARGING_PAYMENT -> REFUNDING_PAYMENT"),
      move("REFUNDING_PAYMENT -> REQUIRES_ATTENTION"),
    ]);
    expect(j.stuckAt).toBe("REFUNDING_PAYMENT");
  });

  it("only travels edges that exist on the map", () => {
    const known = new Set(EDGES.map(edgeKey));
    const j = journey([move("RESERVING_INVENTORY -> CANCELLED")]);
    for (const edge of j.travelled) expect(known.has(edge)).toBe(true);
    expect(STATION[j.current].label).toBe("Cancelled");
  });
});
