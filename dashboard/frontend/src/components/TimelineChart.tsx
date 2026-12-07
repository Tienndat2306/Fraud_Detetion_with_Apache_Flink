"use client";

import { useState } from "react";

export interface TimelinePoint {
  ts: number;
  count: number;
  amount: number;
}

interface TimelineChartProps {
  data: TimelinePoint[];
}

function formatClock(ms: number): string {
  return new Date(ms).toLocaleTimeString("en-GB", {
    hour: "2-digit",
    minute: "2-digit",
    second: "2-digit",
  });
}

function formatMoney(v: number): string {
  return new Intl.NumberFormat("en-US", {
    style: "currency",
    currency: "USD",
    maximumFractionDigits: 0,
  }).format(v);
}

export function TimelineChart({ data }: TimelineChartProps) {
  const [hovered, setHovered] = useState<number | null>(null);

  if (!data || data.length === 0) {
    return (
      <div className="flex h-48 items-center justify-center text-xs text-slate-400">
        Waiting for alert stream...
      </div>
    );
  }

  const width = 620;
  const height = 190;
  const padL = 32;
  const padR = 14;
  const padT = 14;
  const padB = 26;
  const innerW = width - padL - padR;
  const innerH = height - padT - padB;

  const maxCount = Math.max(...data.map((d) => d.count), 1);
  const yTicks = [0, Math.ceil(maxCount / 2), maxCount];

  const points = data.map((d, i) => {
    const x =
      data.length === 1
        ? padL + innerW / 2
        : padL + (i / (data.length - 1)) * innerW;
    const y = padT + innerH - (d.count / maxCount) * innerH;
    return { ...d, x, y };
  });

  const linePath = points
    .map((p, i) => `${i === 0 ? "M" : "L"} ${p.x.toFixed(1)} ${p.y.toFixed(1)}`)
    .join(" ");

  const areaPath =
    points.length > 1
      ? `${linePath} L ${points[points.length - 1].x.toFixed(1)} ${(padT + innerH).toFixed(1)} L ${points[0].x.toFixed(1)} ${(padT + innerH).toFixed(1)} Z`
      : "";

  const activePoint = hovered !== null ? points[hovered] : null;

  return (
    <div className="relative">
      <svg
        viewBox={`0 0 ${width} ${height}`}
        className="h-48 w-full overflow-visible"
        role="img"
        aria-label="Alert velocity timeline"
        onMouseLeave={() => setHovered(null)}
      >
        <defs>
          <linearGradient id="alertAreaGrad" x1="0" y1="0" x2="0" y2="1">
            <stop offset="0%" stopColor="#2563eb" stopOpacity="0.22" />
            <stop offset="100%" stopColor="#2563eb" stopOpacity="0.01" />
          </linearGradient>
        </defs>

        {/* Horizontal gridlines */}
        {yTicks.map((tick, idx) => {
          const y = padT + innerH - (tick / maxCount) * innerH;
          return (
            <g key={`${tick}-${idx}`}>
              <line
                x1={padL}
                y1={y}
                x2={width - padR}
                y2={y}
                stroke="#e2e8f0"
                strokeDasharray={tick === 0 ? undefined : "3 3"}
              />
              <text
                x={padL - 8}
                y={y + 3.5}
                textAnchor="end"
                className="fill-slate-400 font-mono text-[10px]"
              >
                {tick}
              </text>
            </g>
          );
        })}

        {/* Area & Line */}
        {areaPath && <path d={areaPath} fill="url(#alertAreaGrad)" />}
        <path
          d={linePath}
          fill="none"
          stroke="#1e40af"
          strokeWidth={2}
          strokeLinejoin="round"
          strokeLinecap="round"
        />

        {/* Hover guide */}
        {activePoint && (
          <line
            x1={activePoint.x}
            y1={padT}
            x2={activePoint.x}
            y2={padT + innerH}
            stroke="#93c5fd"
            strokeDasharray="3 3"
          />
        )}

        {/* Data dots + hit zones */}
        {points.map((p, i) => {
          const isActive = hovered === i;
          return (
            <g key={i}>
              <circle
                cx={p.x}
                cy={p.y}
                r={isActive ? 4.5 : 2.5}
                className={
                  isActive
                    ? "fill-blue-700 stroke-white stroke-2"
                    : "fill-blue-600"
                }
              />
              <rect
                x={p.x - innerW / Math.max(points.length * 2, 1)}
                y={padT}
                width={innerW / Math.max(points.length, 1)}
                height={innerH}
                fill="transparent"
                className="cursor-pointer"
                onMouseEnter={() => setHovered(i)}
              />
            </g>
          );
        })}

        {/* X-axis edge timestamps */}
        <text
          x={padL}
          y={height - 4}
          textAnchor="start"
          className="fill-slate-400 font-mono text-[10px]"
        >
          {formatClock(points[0].ts)}
        </text>
        {points.length > 1 && (
          <text
            x={width - padR}
            y={height - 4}
            textAnchor="end"
            className="fill-slate-400 font-mono text-[10px]"
          >
            {formatClock(points[points.length - 1].ts)}
          </text>
        )}
      </svg>

      {/* Floating Tooltip */}
      {activePoint && (
        <div className="pointer-events-none absolute top-1 right-2 rounded-lg border border-slate-200 bg-white/95 px-2.5 py-1.5 text-xs shadow-sm backdrop-blur">
          <div className="font-mono text-[11px] text-slate-500">
            {formatClock(activePoint.ts)}
          </div>
          <div className="mt-0.5 flex items-center gap-2 font-mono font-semibold text-slate-900">
            <span>{activePoint.count} alerts</span>
            <span className="text-slate-300">·</span>
            <span className="text-blue-700">{formatMoney(activePoint.amount)}</span>
          </div>
        </div>
      )}
    </div>
  );
}
