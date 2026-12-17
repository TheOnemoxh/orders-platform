import type { SagaState, TimelineEntry } from "./api";

/** The saga drawn as a two-line route map: work on top, compensations running back below. */

export type StationId = SagaState | "ACCEPTED";

export interface Station {
  id: StationId;
  label: string;
  x: number;
  y: number;
}

export const TOP = 54;
export const BOTTOM = 176;

export const STATIONS: Station[] = [
  { id: "ACCEPTED", label: "Order accepted", x: 50, y: TOP },
  { id: "RESERVING_INVENTORY", label: "Reserve stock", x: 214, y: TOP },
  { id: "CHARGING_PAYMENT", label: "Charge card", x: 400, y: TOP },
  { id: "SCHEDULING_SHIPMENT", label: "Book carrier", x: 586, y: TOP },
  { id: "CONFIRMED", label: "Confirmed", x: 752, y: TOP },
  { id: "CANCELLED", label: "Cancelled", x: 50, y: BOTTOM },
  { id: "RELEASING_INVENTORY", label: "Release stock", x: 214, y: BOTTOM },
  { id: "REFUNDING_PAYMENT", label: "Refund card", x: 400, y: BOTTOM },
  { id: "CANCELLING_SHIPMENT", label: "Cancel booking", x: 586, y: BOTTOM },
];

export const STATION = Object.fromEntries(STATIONS.map((s) => [s.id, s])) as Record<
  StationId,
  Station
>;

export type Edge = readonly [StationId, StationId];

export const EDGES: Edge[] = [
  ["ACCEPTED", "RESERVING_INVENTORY"],
  ["RESERVING_INVENTORY", "CHARGING_PAYMENT"],
  ["CHARGING_PAYMENT", "SCHEDULING_SHIPMENT"],
  ["SCHEDULING_SHIPMENT", "CONFIRMED"],
  ["RESERVING_INVENTORY", "CANCELLED"],
  ["RESERVING_INVENTORY", "RELEASING_INVENTORY"],
  ["CHARGING_PAYMENT", "RELEASING_INVENTORY"],
  ["CHARGING_PAYMENT", "REFUNDING_PAYMENT"],
  ["SCHEDULING_SHIPMENT", "REFUNDING_PAYMENT"],
  ["SCHEDULING_SHIPMENT", "CANCELLING_SHIPMENT"],
  ["CANCELLING_SHIPMENT", "REFUNDING_PAYMENT"],
  ["REFUNDING_PAYMENT", "RELEASING_INVENTORY"],
  ["RELEASING_INVENTORY", "CANCELLED"],
];

export const edgeKey = ([a, b]: Edge) => `${a}>${b}`;

export const isCompensation = ([, to]: Edge) => STATION[to].y === BOTTOM;

export interface Journey {
  /** Stations in the order the saga visited them. */
  path: StationId[];
  travelled: Set<string>;
  current: StationId;
  /** Set when a compensation gave up and a person has to step in. */
  stuckAt: StationId | null;
}

export function journey(timeline: TimelineEntry[]): Journey {
  const path: StationId[] = ["ACCEPTED", "RESERVING_INVENTORY"];
  let stuckAt: StationId | null = null;
  for (const entry of timeline) {
    if (entry.kind !== "state" || !entry.name.includes(" -> ")) continue;
    const target = entry.name.split(" -> ")[1] as SagaState;
    if (target === "REQUIRES_ATTENTION") {
      stuckAt = path[path.length - 1];
      continue;
    }
    if (path[path.length - 1] !== target) path.push(target);
  }
  const travelled = new Set<string>();
  for (let i = 1; i < path.length; i++) travelled.add(edgeKey([path[i - 1], path[i]]));
  return { path, travelled, current: path[path.length - 1], stuckAt };
}

/** A gentle S-curve between the two lines, a straight run along one. */
export function edgePath([a, b]: Edge): string {
  const from = STATION[a];
  const to = STATION[b];
  if (from.y === to.y) return `M ${from.x} ${from.y} L ${to.x} ${to.y}`;
  const mid = (from.y + to.y) / 2;
  return `M ${from.x} ${from.y} C ${from.x} ${mid}, ${to.x} ${mid}, ${to.x} ${to.y}`;
}
