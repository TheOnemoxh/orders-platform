import type { TimelineEntry } from "./api";
import { detail, sentence, service } from "./describe";

const KIND_LABEL: Record<TimelineEntry["kind"], string> = {
  state: "step",
  command: "sent",
  reply: "received",
  event: "published",
  timeout: "timeout",
  ignored: "ignored",
  manual: "by hand",
};

export function MessageLog({ timeline }: { timeline: TimelineEntry[] }) {
  if (timeline.length === 0) return null;
  const start = new Date(timeline[0].at).getTime();
  return (
    <ol className="log">
      {timeline.map((entry) => {
        const elapsed = (new Date(entry.at).getTime() - start) / 1000;
        const note = detail(entry);
        return (
          <li key={entry.id} className={`log-row log-${entry.kind}`}>
            <span className="log-time">+{elapsed.toFixed(3)} s</span>
            <span className="log-kind">{KIND_LABEL[entry.kind]}</span>
            <span className="log-service">{service(entry)}</span>
            <span className="log-text">
              {sentence(entry)}
              {note && <span className="log-note">{note}</span>}
            </span>
          </li>
        );
      })}
    </ol>
  );
}
