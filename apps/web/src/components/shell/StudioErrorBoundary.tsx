"use client";

import React from "react";
import { AlertTriangle, RotateCcw } from "lucide-react";

interface StudioErrorBoundaryProps {
  studioName: string;
  children: React.ReactNode;
}

interface StudioErrorBoundaryState {
  hasError: boolean;
  errorMessage: string | null;
}

export class StudioErrorBoundary extends React.Component<
  StudioErrorBoundaryProps,
  StudioErrorBoundaryState
> {
  constructor(props: StudioErrorBoundaryProps) {
    super(props);
    this.state = { hasError: false, errorMessage: null };
  }

  static getDerivedStateFromError(error: Error): StudioErrorBoundaryState {
    return {
      hasError: true,
      errorMessage: error?.message || "Unexpected rendering error.",
    };
  }

  render() {
    if (this.state.hasError) {
      return (
        <div className="flex-1 flex items-center justify-center p-6 bg-[#F5F3EC]">
          <div className="max-w-[420px] w-full rounded-[6px] border border-[#F2B5A7] bg-[#FBFAF6] p-4 space-y-3">
            <div className="flex items-center gap-2 text-[#991B1B] font-semibold text-[13px]">
              <AlertTriangle className="w-4 h-4 shrink-0" />
              <span>{this.props.studioName} encountered a rendering error</span>
            </div>
            <p className="text-[12px] font-mono-tabular text-[#5C5952] break-words">
              {this.state.errorMessage}
            </p>
            <button
              type="button"
              onClick={() => this.setState({ hasError: false, errorMessage: null })}
              className="inline-flex items-center gap-1.5 rounded-[4px] bg-[#22211E] hover:bg-[#3A3832] text-[#FBFAF6] px-3 py-1.5 text-[11.5px] font-semibold cursor-pointer"
            >
              <RotateCcw className="w-3.5 h-3.5" />
              <span>Reset View</span>
            </button>
          </div>
        </div>
      );
    }
    return this.props.children;
  }
}
