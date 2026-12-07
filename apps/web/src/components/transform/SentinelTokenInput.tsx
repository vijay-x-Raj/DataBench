"use client";

import React, { useState } from "react";
import { Plus, X } from "lucide-react";
import type { SentinelPreviewTokenMatch } from "@workbench/ts-contracts";

interface SentinelTokenInputProps {
  tokens: string[];
  onChangeTokens: (next: string[]) => void;
  detectedTokens?: Set<string>;
  perTokenMatches?: Record<string, SentinelPreviewTokenMatch>;
  totalRows?: number;
  disabled?: boolean;
  placeholder?: string;
}

export function SentinelTokenInput({
  tokens,
  onChangeTokens,
  detectedTokens,
  perTokenMatches,
  totalRows = 0,
  disabled = false,
  placeholder = "Type value & press Enter...",
}: SentinelTokenInputProps) {
  const [draft, setDraft] = useState("");

  const addDraftToken = (rawValue: string) => {
    const candidate = rawValue.trim();
    if (candidate === "" && rawValue === "") return;
    const tok = candidate === "" ? "" : candidate;
    if (!tokens.includes(tok)) {
      onChangeTokens([...tokens, tok]);
    }
    setDraft("");
  };

  const removeToken = (tok: string) => {
    onChangeTokens(tokens.filter((t) => t !== tok));
  };

  return (
    <div className="space-y-1.5">
      <div className="flex flex-wrap items-center gap-1 p-1.5 rounded-[4px] border border-[#C8C3B4] bg-[#F5F3EC] focus-within:border-[#22211E]">
        {tokens.map((tok, i) => {
          const isDetected = detectedTokens?.has(tok) ?? false;
          const match = perTokenMatches?.[tok];
          const pct =
            match && totalRows > 0
              ? ((match.count / totalRows) * 100).toFixed(1)
              : match
                ? (match.pct * 100).toFixed(1)
                : null;
          return (
            <span
              key={`${tok}-${i}`}
              className={`inline-flex items-center gap-1 px-1.5 py-0.5 rounded-[3px] border text-[11px] font-mono-tabular ${
                isDetected
                  ? "bg-[#FEF3C7] border-[#FCD34D] text-[#92400E]"
                  : "bg-[#FBFAF6] border-[#C8C3B4] text-[#22211E]"
              }`}
            >
              <span className="max-w-[140px] truncate font-medium">
                {tok === "" ? "(empty)" : tok}
              </span>
              {match && (
                <span className="text-[10px] text-[#5C5952] font-normal">
                  {match.count.toLocaleString()}
                  {pct !== null ? ` (${pct}%)` : ""}
                </span>
              )}
              <button
                type="button"
                disabled={disabled}
                onClick={() => removeToken(tok)}
                aria-label={`Remove token ${tok || "empty"}`}
                className="text-[#5C5952] hover:text-[#991B1B] cursor-pointer disabled:opacity-40"
              >
                <X className="w-3 h-3" />
              </button>
            </span>
          );
        })}

        <div className="flex-1 min-w-[120px] flex items-center gap-1">
          <input
            type="text"
            value={draft}
            disabled={disabled}
            onChange={(e) => setDraft(e.target.value)}
            onKeyDown={(e) => {
              if (e.key === "Enter") {
                e.preventDefault();
                if (draft.trim() !== "") {
                  addDraftToken(draft);
                }
              } else if (e.key === "Backspace" && draft === "" && tokens.length > 0) {
                e.preventDefault();
                onChangeTokens(tokens.slice(0, -1));
              }
            }}
            placeholder={placeholder}
            className="w-full bg-transparent px-1 py-0.5 text-[11px] font-mono-tabular text-[#22211E] placeholder:text-[#69655C] focus:outline-none"
          />
          {draft.trim() !== "" && (
            <button
              type="button"
              disabled={disabled}
              onClick={() => addDraftToken(draft)}
              title="Add token"
              aria-label="Add sentinel token"
              className="shrink-0 p-0.5 rounded-[3px] bg-[#22211E] text-[#FBFAF6] hover:bg-[#3A3832] cursor-pointer"
            >
              <Plus className="w-3 h-3" />
            </button>
          )}
        </div>
      </div>
    </div>
  );
}
