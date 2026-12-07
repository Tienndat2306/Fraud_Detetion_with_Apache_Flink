"use client";

import { RefreshIcon } from "@/components/Icons";

export interface EvalMetrics {
  tp: number;
  fp: number;
  fn: number;
  tn: number;
  precision: number;
  recall: number;
  f1: number;
  alertCount: number;
  totalGroundTruth?: number;
  fraudCount?: number;
  normalCount?: number;
  ruleId?: string;
}

export interface EvaluationData {
  available: boolean;
  source: "output" | "results" | "none";
  overall: EvalMetrics | null;
  byRule: EvalMetrics[];
}

const RULE_BADGE: Record<string, string> = {
  R1: "bg-amber-50 text-amber-800 border-amber-200",
  R2: "bg-blue-50 text-blue-800 border-blue-200",
  R3: "bg-violet-50 text-violet-800 border-violet-200",
  R4: "bg-rose-50 text-rose-800 border-rose-200",
};

interface EvaluationViewProps {
  data: EvaluationData | null;
  loading: boolean;
  onRefresh: () => void;
}

export function EvaluationView({
  data,
  loading,
  onRefresh,
}: EvaluationViewProps) {
  const overall = data?.overall;

  if (!data || !data.available || !overall) {
    return (
      <div className="rounded-xl border border-slate-200/90 bg-white p-10 text-center shadow-2xs">
        <p className="text-sm text-slate-500">No evaluation CSV available yet.</p>
        <button
          type="button"
          onClick={onRefresh}
          className="mt-3 inline-flex cursor-pointer items-center gap-1.5 rounded-lg border border-slate-200 bg-white px-3 py-1.5 text-xs font-medium text-slate-700 hover:bg-slate-50"
        >
          <RefreshIcon className={`h-3.5 w-3.5 ${loading ? "animate-spin" : ""}`} />
          <span>Refresh</span>
        </button>
      </div>
    );
  }

  return (
    <div className="space-y-5">
      {/* Top bar inside Evaluation */}
      <div className="flex items-center justify-between">
        <div className="flex items-center gap-2 text-xs text-slate-500">
          <span className="font-mono rounded-md border border-slate-200 bg-white px-2 py-0.5 text-slate-700">
            {data.source === "output" ? "output/*.csv" : "results/*_run1.csv"}
          </span>
          <span className="font-mono">
            {overall.totalGroundTruth?.toLocaleString()} txns ·{" "}
            {overall.fraudCount?.toLocaleString()} fraud
          </span>
        </div>

        <button
          type="button"
          onClick={onRefresh}
          disabled={loading}
          className="inline-flex cursor-pointer items-center gap-1.5 rounded-lg border border-slate-200 bg-white px-3 py-1.5 text-xs font-medium text-slate-700 transition hover:bg-slate-50 disabled:opacity-60"
        >
          <RefreshIcon
            className={`h-3.5 w-3.5 text-slate-500 ${loading ? "animate-spin" : ""}`}
          />
          <span>Re-evaluate</span>
        </button>
      </div>

      {/* 4 Core Metric KPIs */}
      <section className="grid grid-cols-2 gap-3.5 lg:grid-cols-4">
        <MetricCard
          label="Precision"
          value={`${overall.precision.toFixed(2)}%`}
          accent="text-blue-700"
        />
        <MetricCard
          label="Recall"
          value={`${overall.recall.toFixed(2)}%`}
          accent="text-amber-700"
        />
        <MetricCard
          label="F1-Score"
          value={`${overall.f1.toFixed(2)}%`}
          accent="text-emerald-700"
        />
        <MetricCard
          label="Alerts Evaluated"
          value={overall.alertCount.toLocaleString()}
          accent="text-slate-900"
        />
      </section>

      {/* Per-Rule Breakdown + Confusion Matrix */}
      <section className="grid grid-cols-1 gap-5 lg:grid-cols-12">
        {/* Per-Rule Table */}
        <div className="overflow-hidden rounded-xl border border-slate-200/90 bg-white shadow-2xs lg:col-span-8">
          <div className="border-b border-slate-100 px-5 py-3.5">
            <h2 className="text-xs font-semibold uppercase tracking-wider text-slate-500">
              Performance by Rule
            </h2>
          </div>

          <div className="overflow-x-auto">
            <table className="w-full text-left text-sm">
              <thead className="bg-slate-50/80">
                <tr className="border-b border-slate-100 text-xs font-medium text-slate-500">
                  <th className="px-5 py-2.5">Rule</th>
                  <th className="px-4 py-2.5 text-right">TP</th>
                  <th className="px-4 py-2.5 text-right">FP</th>
                  <th className="px-4 py-2.5 text-right">Precision</th>
                  <th className="px-4 py-2.5 text-right">Recall</th>
                  <th className="px-5 py-2.5 text-right">F1</th>
                </tr>
              </thead>
              <tbody className="divide-y divide-slate-100">
                {data.byRule.map((r) => {
                  const badge =
                    RULE_BADGE[r.ruleId ?? ""] ??
                    "bg-slate-100 text-slate-700 border-slate-200";
                  return (
                    <tr
                      key={r.ruleId}
                      className="transition-colors hover:bg-slate-50/70"
                    >
                      <td className="px-5 py-3">
                        <span
                          className={`inline-block rounded-md border px-2 py-0.5 font-mono text-xs font-semibold ${badge}`}
                        >
                          {r.ruleId}
                        </span>
                      </td>
                      <td className="px-4 py-3 text-right font-mono text-xs tabular-nums text-emerald-700">
                        {r.tp}
                      </td>
                      <td className="px-4 py-3 text-right font-mono text-xs tabular-nums text-rose-600">
                        {r.fp}
                      </td>
                      <td className="px-4 py-3 text-right font-mono text-xs font-semibold tabular-nums text-slate-900">
                        {r.precision.toFixed(1)}%
                      </td>
                      <td className="px-4 py-3 text-right font-mono text-xs tabular-nums text-slate-700">
                        {r.recall.toFixed(1)}%
                      </td>
                      <td className="px-5 py-3 text-right font-mono text-xs font-semibold tabular-nums text-blue-700">
                        {r.f1.toFixed(1)}%
                      </td>
                    </tr>
                  );
                })}
              </tbody>
            </table>
          </div>
        </div>

        {/* 2x2 Confusion Matrix */}
        <div className="rounded-xl border border-slate-200/90 bg-white p-5 shadow-2xs lg:col-span-4">
          <h2 className="mb-3.5 text-xs font-semibold uppercase tracking-wider text-slate-500">
            Confusion Matrix
          </h2>
          <div className="grid grid-cols-2 gap-3">
            <MatrixCell
              code="TP"
              label="True Positive"
              value={overall.tp}
              style="border-emerald-200 bg-emerald-50/70 text-emerald-800"
            />
            <MatrixCell
              code="FP"
              label="False Positive"
              value={overall.fp}
              style="border-rose-200 bg-rose-50/70 text-rose-800"
            />
            <MatrixCell
              code="FN"
              label="False Negative"
              value={overall.fn}
              style="border-amber-200 bg-amber-50/70 text-amber-800"
            />
            <MatrixCell
              code="TN"
              label="True Negative"
              value={overall.tn}
              style="border-slate-200 bg-slate-50 text-slate-700"
            />
          </div>
        </div>
      </section>
    </div>
  );
}

function MetricCard({
  label,
  value,
  accent,
}: {
  label: string;
  value: string;
  accent: string;
}) {
  return (
    <div className="rounded-xl border border-slate-200/90 bg-white px-4 py-4 shadow-2xs">
      <div className="text-xs font-medium text-slate-500">{label}</div>
      <div
        className={`mt-2 font-mono text-2xl font-semibold tracking-tight tabular-nums ${accent}`}
      >
        {value}
      </div>
    </div>
  );
}

function MatrixCell({
  code,
  label,
  value,
  style,
}: {
  code: string;
  label: string;
  value: number;
  style: string;
}) {
  return (
    <div className={`rounded-xl border p-3.5 ${style}`}>
      <div className="font-mono text-[11px] font-semibold opacity-80">
        {code}
      </div>
      <div className="mt-1 font-mono text-xl font-semibold tabular-nums">
        {value.toLocaleString()}
      </div>
      <div className="mt-0.5 text-[11px] opacity-75">{label}</div>
    </div>
  );
}
