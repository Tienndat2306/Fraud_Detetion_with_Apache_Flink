"use client";

interface RuleDonutChartProps {
  byRule: Record<string, number>;
  total: number;
  selectedRule: string;
  onSelectRule: (rule: string) => void;
}

const RULE_META = [
  { id: "R1", stroke: "#d97706", dot: "bg-amber-500", activeBg: "bg-amber-50 border-amber-200" },
  { id: "R2", stroke: "#2563eb", dot: "bg-blue-600", activeBg: "bg-blue-50 border-blue-200" },
  { id: "R3", stroke: "#7c3aed", dot: "bg-violet-600", activeBg: "bg-violet-50 border-violet-200" },
  { id: "R4", stroke: "#e11d48", dot: "bg-rose-600", activeBg: "bg-rose-50 border-rose-200" },
] as const;

export function RuleDonutChart({
  byRule,
  total,
  selectedRule,
  onSelectRule,
}: RuleDonutChartProps) {
  const radius = 50;
  const circumference = 2 * Math.PI * radius;

  let offset = 0;
  const segments = RULE_META.map((rule) => {
    const count = byRule[rule.id] ?? 0;
    const pct = total > 0 ? count / total : 0;
    const length = pct * circumference;
    const seg = { ...rule, count, pct, length, offset };
    offset += length;
    return seg;
  });

  return (
    <div className="flex flex-col items-center gap-4 sm:flex-row sm:items-center sm:justify-between">
      {/* Donut SVG */}
      <div className="relative h-32 w-32 shrink-0">
        <svg viewBox="0 0 128 128" className="h-full w-full -rotate-90" role="img" aria-label="Alerts by rule">
          <circle
            cx="64"
            cy="64"
            r={radius}
            fill="none"
            stroke="#f1f5f9"
            strokeWidth="14"
          />
          {total > 0 &&
            segments.map(
              (seg) =>
                seg.count > 0 && (
                  <circle
                    key={seg.id}
                    cx="64"
                    cy="64"
                    r={radius}
                    fill="none"
                    stroke={seg.stroke}
                    strokeWidth={selectedRule === seg.id ? 16 : 14}
                    strokeDasharray={`${seg.length} ${circumference}`}
                    strokeDashoffset={-seg.offset}
                    className="cursor-pointer transition-all duration-300"
                    onClick={() =>
                      onSelectRule(selectedRule === seg.id ? "ALL" : seg.id)
                    }
                  />
                )
            )}
        </svg>
        <div className="pointer-events-none absolute inset-0 flex flex-col items-center justify-center">
          <span className="font-mono text-xl font-semibold text-slate-900">
            {total}
          </span>
          <span className="text-[10px] font-medium uppercase tracking-wider text-slate-400">
            Total
          </span>
        </div>
      </div>

      {/* Interactive Legend */}
      <div className="grid w-full grid-cols-2 gap-2 sm:grid-cols-1">
        {segments.map((seg) => {
          const isActive = selectedRule === seg.id;
          return (
            <button
              key={seg.id}
              type="button"
              onClick={() => onSelectRule(isActive ? "ALL" : seg.id)}
              aria-pressed={isActive}
              className={`flex cursor-pointer items-center justify-between rounded-lg border px-2.5 py-1.5 text-xs transition ${
                isActive
                  ? seg.activeBg
                  : "border-transparent bg-slate-50/80 hover:border-slate-200 hover:bg-slate-100/70"
              }`}
            >
              <span className="flex items-center gap-2 font-medium text-slate-700">
                <span className={`h-2 w-2 rounded-full ${seg.dot}`} />
                <span className="font-mono font-semibold">{seg.id}</span>
              </span>
              <span className="font-mono tabular-nums text-slate-600">
                {seg.count}{" "}
                <span className="text-slate-400">
                  ({Math.round(seg.pct * 100)}%)
                </span>
              </span>
            </button>
          );
        })}
      </div>
    </div>
  );
}
