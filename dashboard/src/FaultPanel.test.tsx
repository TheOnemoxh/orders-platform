// @vitest-environment jsdom
import { act, cleanup, fireEvent, render, screen } from "@testing-library/react";
import { afterEach, describe, expect, it, vi } from "vitest";
import { FaultPanel } from "./FaultPanel";

const CONFIG = {
  step_timeout_seconds: 10,
  retry_delays: [0.5, 1, 2, 4],
  compensation_retry_seconds: [30, 120],
  max_compensation_attempts: 5,
};

function fakeApi() {
  const calls: { method: string; url: string; body?: unknown }[] = [];
  const fetchMock = vi.fn(async (url: string, init?: RequestInit) => {
    const method = init?.method ?? "GET";
    calls.push({ method, url, body: init?.body ? JSON.parse(String(init.body)) : undefined });
    const body = url.includes("payment")
      ? { failure_rate: 0.3, latency_ms: 0, decline_all: false }
      : { latency_ms: 0, fail_all: false };
    return new Response(JSON.stringify(method === "PUT" ? JSON.parse(String(init?.body)) : body));
  });
  vi.stubGlobal("fetch", fetchMock);
  return calls;
}

afterEach(() => {
  cleanup();
  vi.unstubAllGlobals();
  vi.useRealTimers();
});

describe("FaultPanel", () => {
  it("shows the server's settings without writing them back", async () => {
    vi.useFakeTimers();
    const calls = fakeApi();
    render(<FaultPanel config={CONFIG} />);
    await act(async () => {
      await vi.runAllTimersAsync();
    });
    expect(screen.getByText("30%")).toBeTruthy();
    expect(calls.filter((c) => c.method === "PUT")).toEqual([]);
    expect(screen.getByText(/stop waiting after 10 s/)).toBeTruthy();
    expect(screen.getByText(/retried after 0\.5 s, 1 s, 2 s, 4 s/)).toBeTruthy();
  });

  it("saves only after the visitor changes something", async () => {
    vi.useFakeTimers();
    const calls = fakeApi();
    render(<FaultPanel config={CONFIG} />);
    await act(async () => {
      await vi.runAllTimersAsync();
    });
    fireEvent.click(screen.getByLabelText("Every carrier is down"));
    await act(async () => {
      await vi.advanceTimersByTimeAsync(300);
    });
    const puts = calls.filter((c) => c.method === "PUT");
    expect(puts.map((c) => c.url).sort()).toEqual(["/api/payment/admin/chaos", "/api/shipping/admin/chaos"]);
    expect(puts.find((c) => c.url.includes("shipping"))?.body).toEqual({ latency_ms: 0, fail_all: true });
  });
});
