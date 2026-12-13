// The Kafka call a dialog makes, and Kafka's refusal of it.
import { CodeIcon, OctagonXIcon } from "lucide-react";
import type { KafkaRefusal } from "@/api/types/KafkaRefusal";
import type { Tok } from "@/api/types/Tok";
import { Spans } from "@/components/app/spans";
import { cn } from "@/lib/utils";

/** The Kafka call a dialog makes, line by line, as the server wrote it. */
export function CallBox({ lines, title = "The call", className }: { lines: Array<Array<[Tok, string]>>; title?: string; className?: string }) {
  return (
    <div className={cn("min-w-0 rounded-lg border bg-well p-3", className)} data-testid="call-box">
      <div className="mb-2 flex items-center gap-1.5 text-[11.5px] font-medium tracking-[0.06em] text-muted-foreground uppercase">
        <CodeIcon className="size-3.5" aria-hidden /> {title}
      </div>
      <pre className="overflow-x-auto font-mono text-[12.5px] leading-5 whitespace-pre text-foreground">
        {lines.map((l, i) => (
          <div key={i}>
            {l.length === 0
              ? " "
              : l.map(([tok, text], j) => (
                  <span key={j} className={cn(tok === "keyword" && "font-semibold text-link", tok === "str" && "text-good")}>
                    {text}
                  </span>
                ))}
          </div>
        ))}
      </pre>
    </div>
  );
}

/** Kafka's refusal: its error name and number, its sentence, and the console's reading where it has one. */
export function RefusalPanel({ refusal, className }: { refusal: KafkaRefusal; className?: string }) {
  return (
    <div role="alert" className={cn("flex gap-3 rounded-lg border border-bad/30 bg-bad/5 p-4 text-[13.5px]", className)} data-testid="refusal">
      <OctagonXIcon className="mt-0.5 size-4 shrink-0 text-bad" aria-hidden />
      <div className="min-w-0 flex-1">
        <div className="flex flex-wrap items-baseline gap-x-2">
          <b className="font-mono font-semibold text-bad" data-testid="refusal-name">
            {refusal.name}
          </b>
          <span className="font-mono text-[12px] text-muted-foreground">({refusal.code})</span>
        </div>
        <p className="mt-1 break-words text-foreground" data-testid="refusal-message">
          {refusal.message}
        </p>
        {refusal.rule && (
          <p className="mt-2 text-muted-foreground">
            <Spans spans={refusal.rule} />
          </p>
        )}
        {refusal.would_pass && (
          <p className="mt-1 text-muted-foreground">
            <b className="font-semibold text-foreground">What would pass: </b>
            <Spans spans={refusal.would_pass} />
          </p>
        )}
      </div>
    </div>
  );
}
