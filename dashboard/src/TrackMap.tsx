import type { Order } from "./api";
import { EDGES, edgeKey, edgePath, isCompensation, journey, STATIONS } from "./track";

export function TrackMap({ order }: { order: Order }) {
  const j = journey(order.timeline ?? []);
  const visited = new Set(j.path);
  const running = order.status === "PENDING";

  return (
    <svg
      className="track"
      viewBox="-10 0 830 226"
      role="img"
      aria-label={`Route of order ${order.id.slice(0, 8)}: ${j.path.join(", ")}`}
    >
      {EDGES.map((edge) => {
        const travelled = j.travelled.has(edgeKey(edge));
        const tone = isCompensation(edge) ? "back" : "forward";
        return (
          <path
            key={edgeKey(edge)}
            d={edgePath(edge)}
            className={travelled ? `edge edge-${tone}` : "edge edge-idle"}
          />
        );
      })}
      {STATIONS.map((s) => {
        const classes = ["station"];
        if (visited.has(s.id)) classes.push("station-visited");
        if (s.id === j.current && running) classes.push("station-current");
        if (s.id === "CONFIRMED" && j.current === "CONFIRMED") classes.push("station-confirmed");
        if (s.id === "CANCELLED" && j.current === "CANCELLED") classes.push("station-cancelled");
        if (s.id === j.stuckAt) classes.push("station-stuck");
        const below = s.y > 100;
        return (
          <g key={s.id} className={classes.join(" ")} transform={`translate(${s.x} ${s.y})`}>
            <circle r="11" className="station-ring" />
            <circle r="4.5" className="station-core" />
            <text y={below ? 40 : -26} textAnchor="middle">
              {s.label}
            </text>
          </g>
        );
      })}
    </svg>
  );
}
