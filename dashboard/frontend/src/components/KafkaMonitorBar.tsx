"use client";

import { RefreshIcon, ServerIcon } from "@/components/Icons";

export interface KafkaPartitionStat {
  partition: number;
  endOffset: number;
  consumed: number;
}

export interface KafkaStatus {
  connected: boolean;
  broker: string;
  topic: string;
  topicExists: boolean;
  partitionCount: number;
  partitions: KafkaPartitionStat[];
  totalTopicMessages: number;
  messagesReceived: number;
  lastMessageAt: number | null;
  checkedAt: number;
  error: string | null;
}

interface KafkaMonitorBarProps {
  status: KafkaStatus | null;
  checking: boolean;
  onCheck: () => void;
}

function formatClock(ms: number | null): string {
  if (!ms) return "-";
  return new Date(ms).toLocaleTimeString("en-GB", {
    hour: "2-digit",
    minute: "2-digit",
    second: "2-digit",
  });
}

export function KafkaMonitorBar({
  status,
  checking,
  onCheck,
}: KafkaMonitorBarProps) {
  const connected = status?.connected ?? false;

  return (
    <section
      aria-label="Kafka status"
      className="flex flex-wrap items-center justify-between gap-3 rounded-xl border border-slate-200/90 bg-white px-4 py-3 shadow-2xs"
    >
      {/* Left: Broker + Topic */}
      <div className="flex flex-wrap items-center gap-2.5 text-xs">
        <span className="flex h-7 w-7 items-center justify-center rounded-lg bg-slate-100 text-slate-600">
          <ServerIcon className="h-3.5 w-3.5" />
        </span>

        <span className="font-semibold text-slate-800">Kafka</span>

        <span
          className={`inline-flex items-center gap-1.5 rounded-full border px-2 py-0.5 text-[11px] font-medium ${
            connected
              ? "border-emerald-200 bg-emerald-50 text-emerald-700"
              : "border-slate-200 bg-slate-100 text-slate-500"
          }`}
        >
          <span
            className={`h-1.5 w-1.5 rounded-full ${
              connected ? "bg-emerald-500" : "bg-slate-400"
            }`}
          />
          {connected ? "Connected" : "Offline"}
        </span>

        <span className="font-mono text-slate-500">
          {status?.broker ?? "localhost:9092"}
        </span>
        <span className="text-slate-300">·</span>
        <span className="font-mono font-medium text-slate-700">
          {status?.topic ?? "fraud-alerts"}
        </span>
      </div>

      {/* Right: Partition Offsets + Last Msg + Check */}
      <div className="flex flex-wrap items-center gap-2 text-xs">
        {connected && status && status.partitions.length > 0 && (
          <div className="flex flex-wrap items-center gap-1.5">
            {status.partitions.map((p) => (
              <span
                key={p.partition}
                className="rounded-md border border-slate-200 bg-slate-50 px-2 py-0.5 font-mono text-[11px] tabular-nums text-slate-700"
                title={`Partition ${p.partition} — offset ${p.endOffset}`}
              >
                P{p.partition}:{" "}
                <strong className="font-semibold text-slate-900">
                  {p.endOffset}
                </strong>
              </span>
            ))}
          </div>
        )}

        {connected && status && !status.topicExists && (
          <span className="font-mono text-[11px] text-amber-700">
            topic pending
          </span>
        )}

        {connected && status?.lastMessageAt && (
          <span className="hidden font-mono text-[11px] tabular-nums text-slate-400 sm:inline">
            Last {formatClock(status.lastMessageAt)}
          </span>
        )}

        <button
          type="button"
          onClick={onCheck}
          disabled={checking}
          className="inline-flex cursor-pointer items-center gap-1.5 rounded-lg border border-slate-200 bg-white px-2.5 py-1 text-xs font-medium text-slate-700 transition hover:bg-slate-50 disabled:cursor-not-allowed disabled:opacity-60 focus-visible:outline-2 focus-visible:outline-blue-700"
        >
          <RefreshIcon
            className={`h-3.5 w-3.5 text-slate-500 ${
              checking ? "animate-spin" : ""
            }`}
          />
          <span>Check</span>
        </button>
      </div>
    </section>
  );
}
