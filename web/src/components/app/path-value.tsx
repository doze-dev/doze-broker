// A long value (a path) with Copy.
import { CopyButton } from "@/components/app/copy-button";
import { cn } from "@/lib/utils";

/** A long value (a path) that wraps at any character instead of running out of its box, with Copy. */
export function PathValue({ value, label = "Copy path", className }: { value: string; label?: string; className?: string }) {
  return (
    <div className={cn("flex min-w-0 items-start gap-2 rounded-lg border bg-well py-1.5 pr-1.5 pl-3", className)} data-slot="path-value">
      <code className="min-w-0 flex-1 py-0.5 font-mono text-[13px] leading-5 break-all text-bright" data-testid="path-text">
        {value}
      </code>
      <CopyButton text={value} what="Path copied" label={label} size="sm" />
    </div>
  );
}
