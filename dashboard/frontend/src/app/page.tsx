"use client";

import { useCallback, useEffect, useMemo, useRef, useState } from "react";
import {
  ActivityIcon,
  DollarIcon,
  ExternalLinkIcon,
  LayersIcon,
  PauseIcon,
  PlayIcon,
  SearchIcon,
  ShieldAlertIcon,
  TrashIcon,
  UsersIcon,
  XIcon,
} from "@/components/Icons";
import {
  EvaluationView,
  type EvaluationData,
} from "@/components/EvaluationView";
import {
  KafkaMonitorBar,
  type KafkaStatus,
} from "@/components/KafkaMonitorBar";
import { RuleDonutChart } from "@/components/RuleDonutChart";
import { TimelineChart, type TimelinePoint } from "@/components/TimelineChart";

interface AlertItem {
  id: number;
  accountId: number;
  amount: number;
  ruleId: string;
  timestamp: number;
}

interface TopAccount {
  accountId: number;
  count: number;
  totalAmount: number;
  rules: string[];
}

interface Summary {
  totalTransactions: number;
  totalAlerts: number;
  flaggedAccounts: number;
  totalAmount: number;
  avgAmount: number;
  topRule: string;
  byRule: Record<string, number>;
  topAccounts: TopAccount[];
  timeline: TimelinePoint[];
  kafkaConnected: boolean;
  source: "kafka" | "csv" | "idle";
  lastUpdated: number;
}

const API_URL = process.env.NEXT_PUBLIC_API_URL || "http://localhost:8000";
const FLINK_UI_URL =
  process.env.NEXT_PUBLIC_FLINK_UI_URL || "http://localhost:8081";
const RULES = ["R1", "R2", "R3", "R4"] as const;

const RULE_BADGE: Record<string, string> = {
  R1: "bg-amber-50 text-amber-800 border-amber-200",
  R2: "bg-blue-50 text-blue-800 border-blue-200",
  R3: "bg-violet-50 text-violet-800 border-violet-200",
  R4: "bg-rose-50 text-rose-800 border-rose-200",
};

const EMPTY_SUMMARY: Summary = {
  totalTransactions: 0,
  totalAlerts: 0,
  flaggedAccounts: 0,
  totalAmount: 0,
  avgAmount: 0,
  topRule: "-",
  byRule: { R1: 0, R2: 0, R3: 0, R4: 0 },
  topAccounts: [],
  timeline: [],
  kafkaConnected: false,
  source: "idle",
  lastUpdated: 0,
};

function formatCurrency(value: number): string {
  return new Intl.NumberFormat("en-US", {
    style: "currency",
    currency: "USD",
    maximumFractionDigits: 2,
  }).format(value);
}

function formatTime(ms: number): string {
  if (!ms) return "-";
  return new Date(ms).toLocaleTimeString("en-GB", {
    hour: "2-digit",
    minute: "2-digit",
    second: "2-digit",
  });
}

export default function DashboardPage() {
  const [activeTab, setActiveTab] = useState<"live" | "eval">("live");
  const [timeWindow, setTimeWindow] = useState<"all" | "5m">("all");
  const [alerts, setAlerts] = useState<AlertItem[]>([]);
  const [summary, setSummary] = useState<Summary>(EMPTY_SUMMARY);
  const [selectedRule, setSelectedRule] = useState<string>("ALL");
  const [accountQuery, setAccountQuery] = useState<string>("");
  const [paused, setPaused] = useState<boolean>(false);
  const [apiOnline, setApiOnline] = useState<boolean>(true);
  const [kafkaStatus, setKafkaStatus] = useState<KafkaStatus | null>(null);
  const [checkingKafka, setCheckingKafka] = useState<boolean>(false);
  const [evalData, setEvalData] = useState<EvaluationData | null>(null);
  const [loadingEval, setLoadingEval] = useState<boolean>(false);
  const pausedRef = useRef(paused);
  const sourceRef = useRef<Summary["source"]>("idle");

  useEffect(() => {
    pausedRef.current = paused;
  }, [paused]);

  const checkKafka = useCallback(async () => {
    setCheckingKafka(true);
    try {
      const res = await fetch(`${API_URL}/api/kafka`);
      if (res.ok) {
        const data: KafkaStatus = await res.json();
        setKafkaStatus(data);
      }
    } catch {
      setKafkaStatus((prev) =>
        prev ? { ...prev, connected: false } : null
      );
    } finally {
      setCheckingKafka(false);
    }
  }, []);

  const fetchEvaluation = useCallback(async () => {
    setLoadingEval(true);
    try {
      const res = await fetch(`${API_URL}/api/evaluation`);
      if (res.ok) {
        const data: EvaluationData = await res.json();
        setEvalData(data);
      }
    } catch {
      // ignore
    } finally {
      setLoadingEval(false);
    }
  }, []);

  const fetchAlerts = useCallback(async () => {
    try {
      const res = await fetch(`${API_URL}/api/alerts?limit=150&window=${timeWindow}`);
      if (!res.ok) throw new Error("API error");
      const data = await res.json();
      const nextSummary = { ...EMPTY_SUMMARY, ...(data.summary ?? {}) };
      sourceRef.current = nextSummary.source;
      setAlerts(data.items ?? []);
      setSummary(nextSummary);
      setApiOnline(true);
    } catch {
      setApiOnline(false);
    }
  }, [timeWindow]);

  useEffect(() => {
    if (activeTab === "eval") {
      fetchEvaluation();
    }
  }, [activeTab, fetchEvaluation]);

  useEffect(() => {
    fetchAlerts();
    checkKafka();

    const interval = setInterval(() => {
      if (!pausedRef.current) {
        checkKafka();
      }
    }, 10000);

    const es = new EventSource(`${API_URL}/api/stream?window=${timeWindow}`);
    es.onopen = () => setApiOnline(true);

    es.onmessage = (event) => {
      if (pausedRef.current) return;
      try {
        const msg = JSON.parse(event.data);
        const switchedFromCsv =
          msg.summary &&
          sourceRef.current === "csv" &&
          msg.summary.source === "kafka";

        if (msg.summary) {
          sourceRef.current = msg.summary.source;
          setSummary({ ...EMPTY_SUMMARY, ...msg.summary });
        }
        if (msg.type === "reset") {
          setAlerts([]);
          return;
        }
        if (msg.type === "alert" && msg.alert) {
          setAlerts((prev) => {
            const base = switchedFromCsv
              ? []
              : prev.filter((item) => item.id !== msg.alert.id);
            return [msg.alert, ...base].slice(0, 150);
          });
        } else if (switchedFromCsv) {
          setAlerts([]);
        }
      } catch {
        // ignore malformed frames
      }
    };

    es.onerror = () => setApiOnline(false);

    return () => {
      clearInterval(interval);
      es.close();
    };
  }, [fetchAlerts, checkKafka, timeWindow]);

  const handleTogglePause = () => {
    const next = !paused;
    setPaused(next);
    if (!next) {
      fetchAlerts();
    }
  };

  const handleClear = async () => {
    try {
      const res = await fetch(`${API_URL}/api/clear`, { method: "POST" });
      if (res.ok) {
        const data = await res.json();
        setAlerts([]);
        setSummary({ ...EMPTY_SUMMARY, ...(data.summary ?? {}) });
      }
    } catch {
      // ignore
    }
  };

  const filteredAlerts = useMemo(() => {
    const cleanQuery = accountQuery.replace("#", "").trim();
    return alerts.filter((a) => {
      if (selectedRule !== "ALL" && a.ruleId !== selectedRule) return false;
      if (cleanQuery && !String(a.accountId).includes(cleanQuery)) return false;
      return true;
    });
  }, [alerts, selectedRule, accountQuery]);

  const statusBadge = useMemo(() => {
    if (!apiOnline) {
      return {
        dot: "bg-rose-500",
        ping: false,
        label: "API Offline",
        pill: "bg-rose-50 text-rose-700 border-rose-200",
      };
    }
    if (paused) {
      return {
        dot: "bg-slate-400",
        ping: false,
        label: "Paused",
        pill: "bg-slate-100 text-slate-600 border-slate-200",
      };
    }
    if (summary.source === "kafka" && summary.kafkaConnected) {
      return {
        dot: "bg-emerald-500",
        ping: true,
        label: "Kafka Live",
        pill: "bg-emerald-50 text-emerald-700 border-emerald-200",
      };
    }
    if (summary.source === "csv") {
      return {
        dot: "bg-amber-500",
        ping: false,
        label: "CSV Preview",
        pill: "bg-amber-50 text-amber-800 border-amber-200",
      };
    }
    return {
      dot: "bg-slate-400",
      ping: false,
      label: "Waiting",
      pill: "bg-slate-100 text-slate-600 border-slate-200",
    };
  }, [apiOnline, paused, summary.kafkaConnected, summary.source]);

  const topAccounts = useMemo<TopAccount[]>(() => {
    if (summary.topAccounts && summary.topAccounts.length > 0) {
      return summary.topAccounts;
    }
    if (alerts.length === 0) return [];
    const map = new Map<number, { count: number; totalAmount: number; rules: Set<string> }>();
    for (const a of alerts) {
      const entry = map.get(a.accountId) ?? { count: 0, totalAmount: 0, rules: new Set<string>() };
      entry.count += 1;
      entry.totalAmount += a.amount;
      entry.rules.add(a.ruleId);
      map.set(a.accountId, entry);
    }
    return Array.from(map.entries())
      .map(([accountId, v]) => ({
        accountId,
        count: v.count,
        totalAmount: Math.round(v.totalAmount * 100) / 100,
        rules: Array.from(v.rules).sort(),
      }))
      .sort((a, b) => b.count - a.count || b.totalAmount - a.totalAmount)
      .slice(0, 6);
  }, [summary.topAccounts, alerts]);

  const maxAccCount = Math.max(...topAccounts.map((a) => a.count), 1);

  return (
    <div className="min-h-screen bg-[#f8fafc]">
      {/* Sticky Top Bar */}
      <header className="sticky top-0 z-20 border-b border-slate-200/80 bg-white/90 backdrop-blur">
        <div className="mx-auto flex max-w-6xl items-center justify-between gap-3 px-4 py-3 sm:px-6">
          <div className="flex items-center gap-3">
            <div className="flex h-8 w-8 items-center justify-center rounded-lg bg-blue-700 text-white shadow-xs">
              <ShieldAlertIcon className="h-4 w-4" />
            </div>
            <div className="flex items-center gap-2.5">
              <h1 className="text-base font-semibold tracking-tight text-slate-900">
                Fraud Alerts
              </h1>
              <span
                className={`inline-flex items-center gap-1.5 rounded-full border px-2.5 py-0.5 text-xs font-medium ${statusBadge.pill}`}
              >
                <span className="relative flex h-2 w-2">
                  {statusBadge.ping && (
                    <span className="absolute inline-flex h-full w-full animate-ping rounded-full bg-emerald-400 opacity-75" />
                  )}
                  <span
                    className={`relative inline-flex h-2 w-2 rounded-full ${statusBadge.dot}`}
                  />
                </span>
                {statusBadge.label}
              </span>
            </div>

            {/* Tab Switcher */}
            <div className="ml-2 flex rounded-lg border border-slate-200 bg-slate-100/80 p-0.5 text-xs">
              <button
                type="button"
                onClick={() => setActiveTab("live")}
                className={`cursor-pointer rounded-md px-2.5 py-1 font-medium transition ${
                  activeTab === "live"
                    ? "bg-white text-slate-900 shadow-2xs"
                    : "text-slate-600 hover:text-slate-900"
                }`}
              >
                Live
              </button>
              <button
                type="button"
                onClick={() => setActiveTab("eval")}
                className={`cursor-pointer rounded-md px-2.5 py-1 font-medium transition ${
                  activeTab === "eval"
                    ? "bg-white text-slate-900 shadow-2xs"
                    : "text-slate-600 hover:text-slate-900"
                }`}
              >
                Evaluation
              </button>
            </div>
          </div>

          <div className="flex items-center gap-2">
            {activeTab === "live" && (
              <>
                {/* Time Window Toggle */}
                <div className="flex rounded-lg border border-slate-200 bg-slate-100/80 p-0.5 text-xs">
                  <button
                    type="button"
                    onClick={() => setTimeWindow("all")}
                    className={`cursor-pointer rounded-md px-2 py-1 font-mono text-[11px] font-medium transition ${
                      timeWindow === "all"
                        ? "bg-white text-slate-900 shadow-2xs"
                        : "text-slate-500 hover:text-slate-800"
                    }`}
                  >
                    All
                  </button>
                  <button
                    type="button"
                    onClick={() => setTimeWindow("5m")}
                    className={`cursor-pointer rounded-md px-2 py-1 font-mono text-[11px] font-medium transition ${
                      timeWindow === "5m"
                        ? "bg-white text-slate-900 shadow-2xs"
                        : "text-slate-500 hover:text-slate-800"
                    }`}
                  >
                    Last 5m
                  </button>
                </div>

                <button
                  type="button"
                  onClick={handleTogglePause}
                  className="inline-flex cursor-pointer items-center gap-1.5 rounded-lg border border-slate-200 bg-white px-3 py-1.5 text-xs font-medium text-slate-700 transition hover:bg-slate-50 focus-visible:outline-2 focus-visible:outline-blue-700"
                >
                  {paused ? (
                    <>
                      <PlayIcon className="h-3.5 w-3.5 text-emerald-600" />
                      <span>Resume</span>
                    </>
                  ) : (
                    <>
                      <PauseIcon className="h-3.5 w-3.5 text-slate-500" />
                      <span>Pause</span>
                    </>
                  )}
                </button>
              </>
            )}

            <a
              href={FLINK_UI_URL}
              target="_blank"
              rel="noreferrer"
              className="inline-flex cursor-pointer items-center gap-1.5 rounded-lg border border-blue-200 bg-blue-50 px-3 py-1.5 text-xs font-medium text-blue-800 transition hover:bg-blue-100 focus-visible:outline-2 focus-visible:outline-blue-700"
            >
              <span>Flink UI</span>
              <ExternalLinkIcon className="h-3.5 w-3.5" />
            </a>

            <button
              type="button"
              onClick={handleClear}
              aria-label="Clear alerts"
              className="inline-flex cursor-pointer items-center gap-1.5 rounded-lg border border-slate-200 bg-white px-2.5 py-1.5 text-xs font-medium text-slate-600 transition hover:border-rose-200 hover:bg-rose-50 hover:text-rose-700 focus-visible:outline-2 focus-visible:outline-blue-700"
            >
              <TrashIcon className="h-3.5 w-3.5" />
              <span className="hidden sm:inline">Clear</span>
            </button>
          </div>
        </div>
      </header>

      <main className="mx-auto max-w-6xl space-y-5 px-4 py-6 sm:px-6">
        {activeTab === "eval" ? (
          <EvaluationView
            data={evalData}
            loading={loadingEval}
            onRefresh={fetchEvaluation}
          />
        ) : (
          <>
        {/* KPI Row (5 cards on top row) */}
        <section className="grid grid-cols-2 gap-3 sm:grid-cols-3 lg:grid-cols-5">
          <KpiCard
            label="Transactions"
            value={summary.totalTransactions.toLocaleString()}
            icon={<LayersIcon className="h-4 w-4 text-indigo-700" />}
            iconBg="bg-indigo-50"
          />
          <KpiCard
            label="Total Alerts"
            value={summary.totalAlerts.toLocaleString()}
            icon={<ShieldAlertIcon className="h-4 w-4 text-blue-700" />}
            iconBg="bg-blue-50"
          />
          <KpiCard
            label="Flagged Accounts"
            value={summary.flaggedAccounts.toLocaleString()}
            icon={<UsersIcon className="h-4 w-4 text-violet-700" />}
            iconBg="bg-violet-50"
          />
          <KpiCard
            label="Flagged Volume"
            value={formatCurrency(summary.totalAmount)}
            icon={<DollarIcon className="h-4 w-4 text-amber-700" />}
            iconBg="bg-amber-50"
          />
          <KpiCard
            label="Avg Alert"
            value={formatCurrency(summary.avgAmount)}
            icon={<ActivityIcon className="h-4 w-4 text-emerald-700" />}
            iconBg="bg-emerald-50"
          />
        </section>

        {/* Kafka Monitor Strip */}
        <KafkaMonitorBar
          status={kafkaStatus}
          checking={checkingKafka}
          onCheck={checkKafka}
        />

        {/* Charts Row */}
        <section className="grid grid-cols-1 gap-5 lg:grid-cols-12">
          <div className="rounded-xl border border-slate-200/90 bg-white p-5 shadow-2xs lg:col-span-7">
            <div className="mb-3 flex items-center justify-between">
              <h2 className="text-xs font-semibold uppercase tracking-wider text-slate-500">
                Alert Velocity
              </h2>
              <span className="font-mono text-xs text-slate-400">
                {summary.timeline.length} intervals
              </span>
            </div>
            <TimelineChart data={summary.timeline} />
          </div>

          <div className="rounded-xl border border-slate-200/90 bg-white p-5 shadow-2xs lg:col-span-5">
            <div className="mb-3 flex items-center justify-between">
              <h2 className="text-xs font-semibold uppercase tracking-wider text-slate-500">
                By Rule
              </h2>
              {selectedRule !== "ALL" && (
                <button
                  type="button"
                  onClick={() => setSelectedRule("ALL")}
                  className="cursor-pointer text-xs font-medium text-blue-700 hover:underline"
                >
                  Reset
                </button>
              )}
            </div>
            <RuleDonutChart
              byRule={summary.byRule}
              total={summary.totalAlerts}
              selectedRule={selectedRule}
              onSelectRule={setSelectedRule}
            />
          </div>
        </section>

        {/* Bottom Row: Recent Alerts + Top Accounts */}
        <section className="grid grid-cols-1 gap-5 lg:grid-cols-12">
          {/* Recent Alerts Table */}
          <div className="overflow-hidden rounded-xl border border-slate-200/90 bg-white shadow-2xs lg:col-span-8">
            <div className="flex flex-wrap items-center justify-between gap-2.5 border-b border-slate-100 px-5 py-3.5">
              <div className="flex flex-wrap items-center gap-1.5">
                <FilterPill
                  label="All"
                  active={selectedRule === "ALL"}
                  onClick={() => setSelectedRule("ALL")}
                />
                {RULES.map((r) => (
                  <FilterPill
                    key={r}
                    label={r}
                    active={selectedRule === r}
                    onClick={() => setSelectedRule(r)}
                  />
                ))}
              </div>

              <div className="relative">
                <SearchIcon className="pointer-events-none absolute top-1/2 left-2.5 h-3.5 w-3.5 -translate-y-1/2 text-slate-400" />
                <input
                  type="text"
                  value={accountQuery}
                  onChange={(e) => setAccountQuery(e.target.value)}
                  placeholder="Account #"
                  aria-label="Filter by account ID"
                  className="w-32 rounded-lg border border-slate-200 bg-slate-50 py-1 pr-7 pl-8 font-mono text-xs text-slate-800 placeholder:text-slate-400 focus:border-blue-500 focus:bg-white focus:outline-none"
                />
                {accountQuery && (
                  <button
                    type="button"
                    onClick={() => setAccountQuery("")}
                    aria-label="Clear account filter"
                    className="absolute top-1/2 right-2 -translate-y-1/2 cursor-pointer text-slate-400 hover:text-slate-700"
                  >
                    <XIcon className="h-3.5 w-3.5" />
                  </button>
                )}
              </div>
            </div>

            <div className="max-h-[420px] overflow-auto">
              <table className="w-full text-left text-sm">
                <thead className="sticky top-0 z-10 bg-slate-50/95 backdrop-blur">
                  <tr className="border-b border-slate-100 text-xs font-medium text-slate-500">
                    <th className="px-5 py-2.5">Time</th>
                    <th className="px-4 py-2.5">Rule</th>
                    <th className="px-4 py-2.5">Account</th>
                    <th className="px-5 py-2.5 text-right">Amount</th>
                  </tr>
                </thead>
                <tbody className="divide-y divide-slate-100">
                  {filteredAlerts.length === 0 ? (
                    <tr>
                      <td
                        colSpan={4}
                        className="px-5 py-12 text-center text-xs text-slate-400"
                      >
                        No matching alerts
                      </td>
                    </tr>
                  ) : (
                    filteredAlerts.slice(0, 60).map((alert) => {
                      const badge =
                        RULE_BADGE[alert.ruleId] ??
                        "bg-slate-100 text-slate-700 border-slate-200";
                      return (
                        <tr
                          key={alert.id}
                          className="transition-colors hover:bg-blue-50/40"
                        >
                          <td className="px-5 py-2.5 font-mono text-xs tabular-nums text-slate-500">
                            {formatTime(alert.timestamp)}
                          </td>
                          <td className="px-4 py-2.5">
                            <span
                              className={`inline-block rounded-md border px-2 py-0.5 font-mono text-xs font-semibold ${badge}`}
                            >
                              {alert.ruleId}
                            </span>
                          </td>
                          <td className="px-4 py-2.5">
                            <button
                              type="button"
                              onClick={() =>
                                setAccountQuery(String(alert.accountId))
                              }
                              className="cursor-pointer font-mono text-xs font-medium tabular-nums text-slate-800 hover:text-blue-700 hover:underline"
                            >
                              #{alert.accountId}
                            </button>
                          </td>
                          <td className="px-5 py-2.5 text-right font-mono text-xs font-semibold tabular-nums text-slate-900">
                            {formatCurrency(alert.amount)}
                          </td>
                        </tr>
                      );
                    })
                  )}
                </tbody>
              </table>
            </div>
          </div>

          {/* Top Flagged Accounts */}
          <div className="rounded-xl border border-slate-200/90 bg-white p-5 shadow-2xs lg:col-span-4">
            <div className="mb-3.5 flex items-center justify-between">
              <h2 className="text-xs font-semibold uppercase tracking-wider text-slate-500">
                Top Accounts
              </h2>
              {accountQuery && (
                <button
                  type="button"
                  onClick={() => setAccountQuery("")}
                  className="cursor-pointer text-xs font-medium text-blue-700 hover:underline"
                >
                  All
                </button>
              )}
            </div>

            {topAccounts.length === 0 ? (
              <div className="py-12 text-center text-xs text-slate-400">
                No accounts flagged
              </div>
            ) : (
              <div className="space-y-3">
                {topAccounts.map((acc) => {
                  const pct = (acc.count / maxAccCount) * 100;
                  const isSelected = accountQuery === String(acc.accountId);
                  return (
                    <button
                      key={acc.accountId}
                      type="button"
                      onClick={() =>
                        setAccountQuery(isSelected ? "" : String(acc.accountId))
                      }
                      className={`w-full cursor-pointer rounded-lg border p-2.5 text-left transition ${
                        isSelected
                          ? "border-blue-300 bg-blue-50/70"
                          : "border-slate-100 bg-slate-50/60 hover:border-slate-200 hover:bg-slate-50"
                      }`}
                    >
                      <div className="flex items-center justify-between">
                        <span className="font-mono text-xs font-semibold text-slate-900">
                          #{acc.accountId}
                        </span>
                        <span className="font-mono text-xs font-semibold text-slate-800">
                          {formatCurrency(acc.totalAmount)}
                        </span>
                      </div>
                      <div className="mt-1.5 flex items-center justify-between gap-2">
                        <div className="h-1.5 flex-1 overflow-hidden rounded-full bg-slate-200/80">
                          <div
                            style={{ width: `${pct}%` }}
                            className="h-full rounded-full bg-blue-600 transition-all duration-300"
                          />
                        </div>
                        <span className="font-mono text-[11px] tabular-nums text-slate-500">
                          {acc.count}x
                        </span>
                      </div>
                    </button>
                  );
                })}
              </div>
            )}
          </div>
        </section>
          </>
        )}
      </main>
    </div>
  );
}

function KpiCard({
  label,
  value,
  icon,
  iconBg,
}: {
  label: string;
  value: string;
  icon: React.ReactNode;
  iconBg: string;
}) {
  return (
    <div className="rounded-xl border border-slate-200/90 bg-white px-4 py-4 shadow-2xs transition hover:border-slate-300">
      <div className="flex items-center justify-between">
        <span className="text-xs font-medium text-slate-500">{label}</span>
        <span
          className={`flex h-7 w-7 items-center justify-center rounded-lg ${iconBg}`}
        >
          {icon}
        </span>
      </div>
      <div className="mt-2 font-mono text-2xl font-semibold tracking-tight tabular-nums text-slate-900">
        {value}
      </div>
    </div>
  );
}

function FilterPill({
  label,
  active,
  onClick,
}: {
  label: string;
  active: boolean;
  onClick: () => void;
}) {
  return (
    <button
      type="button"
      onClick={onClick}
      aria-pressed={active}
      className={`cursor-pointer rounded-full border px-2.5 py-1 font-mono text-xs font-medium transition ${
        active
          ? "border-blue-700 bg-blue-700 text-white"
          : "border-slate-200 bg-white text-slate-600 hover:bg-slate-50"
      }`}
    >
      {label}
    </button>
  );
}
